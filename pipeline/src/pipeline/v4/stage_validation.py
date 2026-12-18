"""Admission/reuse validation of actual source and reachable evidence closure."""
from __future__ import annotations

import csv
from copy import deepcopy
from psycopg import sql
from psycopg.rows import dict_row

from . import canonical as c
from .errors import require
from .lineage import lineage_record_id
from . import manifest
from .relations import relation_bundle


def read_rows(conn,table):
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(sql.SQL('SELECT * FROM {}').format(sql.Identifier(*table))).fetchall()


def validate(conn,node,lock,tables,ancestors,*,root):
    collections={}
    for outputs in [*ancestors.values(),tables]:
        for role,table in outputs.items():
            collection=collections.setdefault(role,{})
            for row in read_rows(conn,table):
                # Counts/decimals are checked by the relation encoder. Closure
                # rows contain no SQL Decimal values in their canonical claims.
                collection.setdefault(tuple(table),[]).append(row)
    def rows(role):
        return [row for values in collections.get(role,{}).values() for row in values]
    if node['stage']=='P':
        expected=[{'grant_digest':c.canonical_digest(grant),'decision':grant['decision'],'purposes':grant['purposes'],
                   'territories':grant['territories'],'fields':grant['fields'],'roles':grant['roles']} for grant in lock['grants']]
        actual=read_rows(conn,tables['policy'])
        require(sorted(map(c.canonical_bytes,actual))==sorted(map(c.canonical_bytes,expected)),
                'provenance_broken','Policy output differs from the reviewed grant declarations.','Rebuild the reviewed policy stage.',4)
    if node['stage']=='I':
        from .adapters.fixture import parse
        item=next(item for item in lock['inputs'] if 'I:'+item['role']==node['role'])
        manifest.audit_member(root,deepcopy(item))
        expected=[]
        with manifest.safe_path(root,item['acquisition']['path']).open(encoding='utf-8',newline='') as stream:
            for number,native in enumerate(csv.DictReader(stream),1):
                typed=parse(item['envelope']['product'],native)
                if not typed.get('excluded'):
                    expected.append({'input_id':item['input_id'],'row_number':number,'layer':item['envelope']['layer'],'feature_id':None,'fields':{'native':native,'typed':typed}})
        require(sorted(map(c.canonical_bytes,read_rows(conn,tables['source'])))==sorted(map(c.canonical_bytes,expected)),
                'provenance_broken','Typed source rows differ from the original authorized member.','Restore the source and rebuild its typed adapter.',4)
    if not rows('evidence') and not rows('parent') and not rows('influence') and 'lineage' not in tables:
        return
    # One implementation of evidence IDs, DAG/cycle, exact parent edges and
    # full grant-union closure serves both L generation and independent reuse.
    from .engines.projection import lineage_rows
    expected_lineage=lineage_rows(conn,lock,{**ancestors,'current':tables})
    known={row['evidence_id']:row for row in rows('evidence')}
    sources={(row['input_id'],'row:'+str(row['row_number'])):row for row in rows('source')}
    for record in known.values():
        if record['input_id'] is not None:
            source=sources.get((record['input_id'],record['source_record']))
            require(source is not None,'provenance_broken','Source evidence points outside the declared stable coordinates.','Rebuild the full input/evidence closure.',4)
            facts={key:source[key] for key in ('layer','feature_id','fields')}
            require(c.canonical_bytes(facts)==c.canonical_bytes(record['facts']),'provenance_broken','Source evidence facts differ from their authorized source row.','Rebuild the full evidence closure.',4)
    for role in collections:
        if role in ('evidence','parent','influence','lineage'): continue
        for record in rows(role):
            identifiers=record.get('evidence_ids',[])
            if 'evidence_id' in record: identifiers=[*identifiers,record['evidence_id']]
            require(all(identifier in known for identifier in identifiers),'provenance_broken','A materialized row refers to absent evidence.','Rebuild its full lawful evidence closure.',4)
    if 'lineage' in tables:
        actual=read_rows(conn,tables['lineage'])
        for record in actual:
            require(record['record_id']==lineage_record_id({key:value for key,value in record.items() if key!='record_id'}),
                    'provenance_broken','A flattened lineage row conflicts with its digest.','Rebuild the flattened lineage projection.',4)
        require(sorted(map(c.canonical_bytes,actual))==sorted(map(c.canonical_bytes,expected_lineage)),
                'provenance_broken','Flattened lineage differs from the complete reachable closure.','Rebuild the full lineage projection.',4)
    contract=relation_bundle()['constraints']
    for key in contract['foreign_keys']:
        if key['relation'] not in tables or key['target'] not in collections: continue
        available={tuple(row[field] for field in key['target_fields']) for row in rows(key['target'])}
        require(all(tuple(row[field] for field in key['fields']) in available for row in read_rows(conn,tables[key['relation']])),
                'provenance_broken','A materialized relation has an unresolved foreign key.','Rebuild the complete related output set.',4)
    for relation,target in contract['exact_key_sets'].items():
        if relation in tables and target in collections:
            require({row['postcode_norm'] for row in read_rows(conn,tables[relation])}=={row['postcode_norm'] for row in rows(target)},
                    'provenance_broken','A postcode output does not exactly cover its directory keys.','Rebuild the complete postcode output set.',4)
