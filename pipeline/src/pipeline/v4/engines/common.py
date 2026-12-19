"""Typed PostgreSQL output tables and closed, role-labelled provenance claims."""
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


def create_tables(conn, tables):
    for relation, ref in tables.items():
        fields = []
        for field in relation_schema(relation)["fields"]:
            kind = field["type"]
            native = {"text": "TEXT", "int64": "BIGINT", "boolean": "BOOLEAN", "json": "JSONB"}.get(kind)
            if native is None:
                require(kind.startswith("decimal:"))
                native = "NUMERIC(38," + kind.split(":")[1] + ")"
            fields.append(sql.SQL("{} {} {}").format(sql.Identifier(field["name"]), sql.SQL(native),
                          sql.SQL("" if field["nullable"] else "NOT NULL")))
        conn.execute(sql.SQL("CREATE TABLE {} ({})").format(table(ref), sql.SQL(",").join(fields)))


def insert(conn, tables, relation, values):
    if not values:
        return
    fields = relation_schema(relation)["fields"]
    names = [field["name"] for field in fields]
    data = []
    for value in values:
        require(set(value) == set(names), detail="Engine output fields differ from the pinned relation contract.")
        data.append([Jsonb(value[name]) if field["type"] == "json" else value[name]
                     for name, field in zip(names, fields)])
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
    result = []
    for role, outputs in sorted(parents.items()):
        if role.startswith("I:") and "source" in outputs and (products is None or role[2:].split(".")[0] in products):
            result.extend(rows(conn, outputs["source"]))
    return result


class Evidence:
    """Build canonical IDs outside SQL; every matching/count decision stays in SQL."""
    def __init__(self, conn, lock, parents):
        self.items = {}
        self.known = {}
        self.grants = {item["input_id"]: canonical_digest(next(grant for grant in lock["grants"]
                       if grant["id"] == item["grant_id"])) for item in lock["inputs"]}
        for outputs in parents.values():
            if "evidence" in outputs:
                for row in rows(conn, outputs["evidence"]):
                    self.known[row["evidence_id"]] = row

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
        insert(conn, tables, "evidence", list(self.items.values()))
        insert(conn, tables, "parent", [{"evidence_id": identifier, **parent}
               for identifier, row in self.items.items() for parent in row["parents"]])
