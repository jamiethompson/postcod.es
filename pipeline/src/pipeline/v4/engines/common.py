"""Typed PostgreSQL output tables and closed, role-labelled provenance claims."""
from functools import cache
from itertools import groupby
from operator import itemgetter
from uuid import uuid4

from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from ..canonical import canonical_digest
from ..errors import require
from ..lineage import evidence_id
from ..relations import relation_schema


def table(ref):
    return sql.Identifier(*ref)


def rows(conn, ref):
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(sql.SQL("SELECT * FROM {} ").format(table(ref))).fetchall()


def query(conn, statement, params=None):
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(statement, params).fetchall()


def stream(conn, statement, params=None):
    """Keep PostgreSQL result batches separate from the current logical group."""
    with conn.cursor(name="v4_" + uuid4().hex, row_factory=dict_row) as cursor:
        cursor.itersize = 500
        cursor.execute(statement, params)
        yield from cursor


def grouped_batches(groups):
    """Bound the number of rows retained, except for one indivisible group."""
    batch = []
    size = 0
    for group in groups:
        weight = 1 + sum(len(rows) for rows in group[1:])
        if batch and size + weight > 500:
            yield batch
            batch = []
            size = 0
        batch.append(group)
        size += weight
    if batch:
        yield batch


def postcode_groups(primary, *related):
    """Merge C-ordered secondary streams against unique, ordered directory keys."""
    streams = [groupby(records, itemgetter("postcode_norm")) for records in related]
    heads = [next(groups, None) for groups in streams]
    for row in primary:
        key = row["postcode_norm"]
        matches = []
        for i, groups in enumerate(streams):
            # Some assignments have no admitted directory entry.
            while heads[i] and heads[i][0] < key:
                heads[i] = next(groups, None)
            matches.append(list(heads[i][1]) if heads[i] and heads[i][0] == key else [])
        yield row, *matches


@cache
def _columns(relation):
    return tuple((field["name"], field["type"] == "json") for field in relation_schema(relation)["fields"])


@cache
def column_definitions(relation):
    """Use the same column order and types for working and validation tables."""
    fields = []
    for field in relation_schema(relation)["fields"]:
        kind = field["type"]
        native = {"text": "TEXT", "int64": "BIGINT", "boolean": "BOOLEAN", "json": "JSONB"}.get(kind)
        if native is None:
            require(kind.startswith("decimal:"))
            native = "NUMERIC(38," + kind.split(":")[1] + ")"
        fields.append(sql.SQL("{} {} {}").format(sql.Identifier(field["name"]), sql.SQL(native),
                      sql.SQL("" if field["nullable"] else "NOT NULL")))
    return sql.SQL(",").join(fields)


def create_tables(conn, tables):
    for relation, ref in tables.items():
        conn.execute(sql.SQL("CREATE TABLE {} ({})").format(table(ref), column_definitions(relation)))
        if relation == "evidence":
            conn.execute(sql.SQL("CREATE UNIQUE INDEX ON {} (evidence_id)").format(table(ref)))


def insert(conn, tables, relation, values):
    if not values:
        return
    fields = _columns(relation)
    names = [name for name, _ in fields]
    data = []
    for value in values:
        require(set(value) == set(names), detail="Engine output fields differ from the pinned relation contract.")
        data.append([Jsonb(value[name]) if is_json else value[name]
                     for name, is_json in fields])
    with conn.cursor() as cursor:
        cursor.executemany(sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(table(tables[relation]),
            sql.SQL(",").join(map(sql.Identifier, names)), sql.SQL(",").join(sql.Placeholder() for _ in names)), data)


def append_output(conn, tables, batches, relation, value):
    """Flush at most 500 output rows per relation without retaining a run."""
    batch = batches.setdefault(relation, [])
    batch.append(value)
    if len(batch) == 500:
        insert(conn, tables, relation, batch)
        batch.clear()


def flush_outputs(conn, tables, batches):
    for relation, batch in batches.items():
        insert(conn, tables, relation, batch)
        batch.clear()


def sources(conn, parents, products=None):
    for role, outputs in sorted(parents.items()):
        if role.startswith("I:") and "source" in outputs and (products is None or role[2:].split(".")[0] in products):
            yield from stream(conn, sql.SQL("SELECT * FROM {}").format(table(outputs["source"])))


class Evidence:
    """Build canonical IDs outside SQL; every matching/count decision stays in SQL."""
    def __init__(self, conn, lock, parents):
        self.items = {}
        self.known = {}
        self.conn = conn
        grant_ids = {g["id"]: canonical_digest(g) for g in lock["grants"]}
        self.grants = {item["input_id"]: grant_ids[item["grant_id"]] for item in lock["inputs"]}
        self.parents = [outputs["evidence"] for outputs in parents.values() if "evidence" in outputs]

    def load_grants(self, identifiers):
        """Read only the direct parents used by the next batch of claims."""
        requested = set(identifiers)
        self.known.clear()
        if not requested:
            return
        for ref in self.parents:
            statement = sql.SQL("SELECT evidence_id,grant_digests FROM {} WHERE evidence_id = ANY(%s)").format(table(ref))
            for identifier, grants in self.conn.execute(statement, (list(requested),)):
                require(identifier not in self.known or self.known[identifier]["grant_digests"] == grants,
                        "lineage_mismatch", "Parent grants conflict.", "Review the input closure.", 4)
                self.known[identifier] = {"grant_digests": grants}
        require(self.known.keys() == requested, "provenance_broken",
                "An evidence parent is unavailable.", "Rebuild the complete provenance closure.", 4)

    def source(self, row):
        return self.add(row["input_id"], "row:" + str(row["row_number"]), "fixture_source/1", [],
                        {"layer": row["layer"], "feature_id": row["feature_id"], "fields": row["fields"]},
                        [self.grants[row["input_id"]]])

    def derived(self, method, parents, facts):
        parent_rows = sorted(({"role": role, "parent_evidence_id": parent} for role, parent in set(parents)),
                             key=lambda row: (row["role"].encode(), row["parent_evidence_id"]))
        require(bool(parent_rows), detail="A derived engine claim lacks source parents.")
        grants = sorted({grant for row in parent_rows for grant in
                         self.known[row["parent_evidence_id"]]["grant_digests"]})
        return self.add(None, None, method, parent_rows, facts, grants)

    def add(self, input_id, coordinate, method, parents, facts, grants):
        claim = {"schema": "v4.evidence/1", "input_id": input_id, "source_record": coordinate,
                 "method": method, "grant_digests": grants, "parents": parents, "facts": facts}
        identifier = evidence_id(claim)
        row = {"evidence_id": identifier, **{key: value for key, value in claim.items() if key != "schema"}}
        require(identifier not in self.known or self.known[identifier] == row, "lineage_mismatch",
                "An evidence identity has conflicting contents.", "Rebuild the affected influence closure.", 4)
        self.items[identifier] = self.known[identifier] = row
        return identifier

    def flush(self, conn, tables):
        batches = {}
        for identifier, row in self.items.items():
            append_output(conn, tables, batches, "evidence", row)
            for parent in row["parents"]:
                append_output(conn, tables, batches, "parent", {"evidence_id": identifier, **parent})
        flush_outputs(conn, tables, batches)
        self.items.clear()
        self.known.clear()
