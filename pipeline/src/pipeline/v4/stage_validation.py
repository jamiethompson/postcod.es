"""Admission/reuse validation of actual source and reachable evidence closure."""
from __future__ import annotations

import csv
import hashlib
import io
from copy import deepcopy
from psycopg import sql
from psycopg.rows import dict_row

from . import canonical as c
from .errors import require
from . import manifest
from .relations import relation_bundle


def read_rows(conn,table):
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(sql.SQL('SELECT * FROM {}').format(sql.Identifier(*table))).fetchall()


def validate(conn,node,lock,tables,ancestors,*,root):
    if node['stage']=='I':
        item=next(item for item in lock['inputs'] if 'I:'+item['role']==node['role'])
        if manifest.is_native_geopackage(item):
            from .native_geopackage_intake import validate as validate_native_geopackage
            validate_native_geopackage(conn,root,item,tables)
            return
        if manifest.is_native_names(item):
            from .native_names_intake import validate as validate_native_names
            grant=next(grant for grant in lock['grants'] if grant['id']==item['grant_id'])
            validate_native_names(conn,root,item,tables,scope=lock['scope'],grant=grant)
            return
        if manifest.is_native_ons(item):
            from .native_ons_intake import validate as validate_native_ons
            grant=next(grant for grant in lock['grants'] if grant['id']==item['grant_id'])
            validate_native_ons(conn,root,item,tables,scope=lock['scope'],grant=grant)
            return
        if manifest.is_native_lids(item):
            from .native_lids_intake import validate as validate_native_lids
            validate_native_lids(conn,root,item,tables)
            return
    if node['stage']=='P':
        expected=[{'grant_digest':c.canonical_digest(grant),'decision':grant['decision'],'purposes':grant['purposes'],
                   'territories':grant['territories'],'fields':grant['fields'],'roles':grant['roles']} for grant in lock['grants']]
        actual=read_rows(conn,tables['policy'])
        require(sorted(map(c.canonical_bytes,actual))==sorted(map(c.canonical_bytes,expected)),
                'provenance_broken','Policy output differs from the reviewed grant declarations.','Rebuild the reviewed policy stage.',4)
    if node['stage']=='I':
        from .adapters.fixture import parse,validate_scope
        item=next(item for item in lock['inputs'] if 'I:'+item['role']==node['role'])
        manifest.audit_member(root,deepcopy(item))
        raw=manifest.safe_path(root,item['acquisition']['path']).read_bytes()
        require(hashlib.sha256(raw).hexdigest()==item['envelope']['member_sha256'] and len(raw)==item['envelope']['bytes'],
                'input_digest_mismatch','Source bytes changed before typed source verification.','Restore the immutable locked member.')
        grant=next(grant for grant in lock['grants'] if grant['id']==item['grant_id'])
        expected=[]
        excluded=[]
        with io.StringIO(raw.decode('utf-8'),newline='') as stream:
            for number,native in enumerate(csv.DictReader(stream),1):
                typed=parse(item['envelope']['product'],native)
                validate_scope(item['envelope']['product'],typed,lock['scope'],grant)
                if typed.get('excluded'):
                    excluded.append({'input_id':item['input_id'],'source_record':'row:'+str(number),
                                     'rule_id':'territory_excluded','severity':'excluded','count':1,'diagnostic_reference':None})
                else:
                    expected.append({'input_id':item['input_id'],'row_number':number,'layer':item['envelope']['layer'],'feature_id':None,'fields':{'native':native,'typed':typed}})
        require(len(expected)+len(excluded)==item['envelope']['records'],'input_count_mismatch',
                'Typed source reconciliation differs from the locked record count.','Restore the complete immutable member.')
        require(sorted(map(c.canonical_bytes,read_rows(conn,tables['quarantine'])))==sorted(map(c.canonical_bytes,excluded)),
                'provenance_broken','Typed input exclusions do not reconcile with the authorized source.','Rebuild the complete typed intake and exclusion receipts.',4)
        require(sorted(map(c.canonical_bytes,read_rows(conn,tables['source'])))==sorted(map(c.canonical_bytes,expected)),
                'provenance_broken','Typed source rows differ from the original authorized member.','Restore the source and rebuild its typed adapter.',4)

    if node['stage'] not in ('I', 'P'):
        validate_outputs(conn, lock, tables, ancestors)


def validate_outputs(conn, lock, tables, ancestors):
    """Check the admitted tables themselves. Only the expected L rows need staging."""
    from itertools import batched
    from psycopg.types.json import Jsonb
    from .engines.closure import lineage_rows

    def check(statement, detail):
        require(not conn.execute(statement).fetchone()[0], "provenance_broken", detail,
                "Rebuild the complete related output set.", 4)

    def difference(left, right):
        return sql.SQL("SELECT EXISTS(({}) EXCEPT ({}))").format(left, right)

    bundle = relation_bundle()
    relations = {}
    for outputs in [*ancestors.values(), tables]:
        for role, ref in outputs.items():
            relations.setdefault(role, set()).add(tuple(ref))
    # Let PostgreSQL push projections down to the contributing tables. A
    # diamond in the dependency graph must not duplicate a physical source.
    refs = {}
    for role, members in relations.items():
        if len(members) == 1:
            refs[role] = sql.Identifier(*next(iter(members)))
        else:
            parts = [sql.SQL("SELECT * FROM {}").format(sql.Identifier(*ref)) for ref in sorted(members)]
            refs[role] = sql.SQL("({})").format(sql.SQL(" UNION ALL ").join(parts))
    if "evidence" in refs:
        if "source" in refs:
            # Comparing complete source keys as sets avoids a nested loop
            # through every record sharing the same input identifier.
            observed = sql.SQL("""
                SELECT input_id, source_record, facts FROM {} e WHERE input_id IS NOT NULL
            """).format(refs["evidence"])
            authorized = sql.SQL("""
                SELECT input_id, 'row:' || row_number::text,
                       jsonb_build_object('layer', layer, 'feature_id', feature_id, 'fields', fields)
                FROM {} s
            """).format(refs["source"])
            check(difference(observed, authorized), "Source evidence differs from the authorized record.")
        else:
            check(sql.SQL("SELECT EXISTS(SELECT 1 FROM {} e WHERE input_id IS NOT NULL)").format(
                refs["evidence"]), "Source evidence has no authorized source relation.")

    used = []
    for role, ref in refs.items():
        if role in ("evidence", "parent", "influence", "lineage"):
            continue
        fields = {field["name"] for field in bundle["relations"][role]["fields"]}
        if "evidence_id" in fields:
            used.append(sql.SQL("SELECT evidence_id FROM {} t").format(ref))
        if "evidence_ids" in fields:
            used.append(sql.SQL("SELECT jsonb_array_elements_text(evidence_ids) FROM {} t").format(ref))
    if used:
        known = (sql.SQL("SELECT evidence_id FROM {} e").format(refs["evidence"])
                 if "evidence" in refs else sql.SQL("SELECT NULL::text WHERE FALSE"))
        check(difference(sql.SQL(" UNION ALL ").join(used), known),
              "A materialized row refers to absent evidence.")

    # Every stage verifies the graph. Only lookup has a stored flattened copy.
    expected = lineage_rows(conn, lock, {**ancestors, "current": tables}, flatten="lineage" in tables)
    if "lineage" in tables:
        conn.execute("CREATE TEMP TABLE pg_temp.v4_expected_lineage (body jsonb) ON COMMIT DROP")
        for group in batched(expected, 500):
            with conn.cursor() as cursor:
                with cursor.copy("COPY pg_temp.v4_expected_lineage FROM STDIN") as copy:
                    for row in group:
                        copy.write_row((Jsonb(row),))
        actual = sql.SQL("SELECT to_jsonb(t) FROM {} t").format(sql.Identifier(*tables["lineage"]))
        wanted = sql.SQL("SELECT body FROM pg_temp.v4_expected_lineage")
        check(sql.SQL("""SELECT EXISTS(({} EXCEPT ALL {}) UNION ALL ({} EXCEPT ALL {}))""")
              .format(actual, wanted, wanted, actual),
              "Flattened lineage differs from the complete reachable closure.")
        conn.execute("DROP TABLE pg_temp.v4_expected_lineage")
    else:
        # Verification runs as the generator is consumed.
        for _ in expected:
            pass

    def keys(ref, fields):
        return sql.SQL("SELECT {} FROM {} t").format(sql.SQL(",").join(map(sql.Identifier, fields)), ref)

    contract = bundle["constraints"]
    for key in contract["foreign_keys"]:
        if key["relation"] in tables and key["target"] in refs:
            actual = keys(sql.Identifier(*tables[key["relation"]]), key["fields"])
            wanted = keys(refs[key["target"]], key["target_fields"])
            check(difference(actual, wanted), "A materialized relation has an unresolved foreign key.")
    for role, target in contract["exact_key_sets"].items():
        if role in tables and target in refs:
            actual = keys(sql.Identifier(*tables[role]), ["postcode_norm"])
            wanted = keys(refs[target], ["postcode_norm"])
            check(sql.SQL("SELECT EXISTS(({} EXCEPT {}) UNION ALL ({} EXCEPT {}))").format(
                actual, wanted, wanted, actual), "A postcode output does not exactly cover its directory keys.")
