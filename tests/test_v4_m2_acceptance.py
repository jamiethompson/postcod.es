"""Independent M2 expectations from the preserved pack and reviewed mutations.

Reference checks exercise invented CSVs and a small SQLite join. The separately
enabled PostgreSQL tests exercise the real installed CLI and typed node outputs.
"""
from collections import defaultdict
from contextlib import ExitStack, closing
from copy import deepcopy
import csv
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
sys.path.insert(0, str(ROOT / "scripts/v4_registry"))
HANDOVER = ROOT / "docs/spec/pipeline_v4/handover/r1/12-fixtures.md"

# These are reviewed answers, not values obtained from the implementation.
# Tuple fields: street_name, usrn, property_count, support_share.
GOLDEN_STREETS = {
    "LN11AA": [("West Parade", 101, 13, "0.9286"), ("Park Street", 102, 1, "0.0714")],
    "LN11AB": [("St Peter's Road", 103, 3, "1.0000")],
    "LN11AJ": [("Park Street", 102, 1, "0.5000"), ("West Parade", 101, 1, "0.5000")],
    "LN11AN": [("Park Street", 102, 1, "0.3334"), ("St Peter's Road", 103, 1, "0.3333"),
                ("West Parade", 101, 1, "0.3333")],
}
GOLDEN_DECISIONS = {
    "LN11AA": ("ambiguous", "offer", ["multiple_streets"]),
    "LN11AB": ("suggested", "offer", []),
    "LN11AD": ("insufficient", "manual", ["insufficient_evidence"]),
    "LN11AE": ("insufficient", "manual", ["insufficient_evidence"]),
    "LN11AF": ("insufficient", "manual", ["insufficient_evidence"]),
    "LN11AG": ("not_applicable", "manual", ["retired"]),
    "LN11AH": ("insufficient", "manual", ["insufficient_evidence"]),
    "LN11AJ": ("ambiguous", "offer", ["multiple_streets"]),
    "LN11AN": ("ambiguous", "offer", ["multiple_streets"]),
    "GY11AA": ("unavailable", "manual", ["status_only"]),
    "JE11AA": ("unavailable", "manual", ["status_only"]),
    "IM11AA": ("unavailable", "manual", ["status_only"]),
}
GOLDEN_PROPERTY_TOTALS = {"LN11AA": 14, "LN11AB": 3, "LN11AD": 1, "LN11AE": 1,
                          "LN11AF": 0, "LN11AG": 1, "LN11AH": 1, "LN11AJ": 2, "LN11AN": 3,
                          "GY11AA": 0, "JE11AA": 0, "IM11AA": 0}


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        return next(reader), list(reader)


def write_csv(path, header, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def generate_reference(root):
    """Execute the reviewed, preserved generator only in an owned directory."""
    text = HANDOVER.read_text(encoding="utf-8")
    source = text.split("```python\n", 1)[1].split("\n```", 1)[0]
    script = root.parent / "reference_generator.py"
    script.write_text(source, encoding="utf-8")
    completed = subprocess.run([sys.executable, str(script), str(root)], check=True,
                               capture_output=True, text=True)
    return completed.stdout.strip()


def reference_memberships(root):
    """Small independent relational control; no production helpers or hashing."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript("""
            CREATE TABLE property_postcode(uprn INTEGER, postcode_norm TEXT);
            CREATE TABLE property_street(uprn INTEGER, usrn INTEGER);
            CREATE TABLE road_street(toid TEXT, usrn INTEGER);
            CREATE TABLE road_name(toid TEXT, street_name TEXT);
            CREATE TABLE directory(postcode_norm TEXT, terminated_ym TEXT);
        """)
        for name in ("part01.csv", "part02.csv"):
            _, rows = read_csv(root / name)
            conn.executemany("INSERT INTO property_postcode VALUES (?, ?)",
                             [(int(uprn), postcode.replace(" ", "")) for uprn, postcode in rows])
        _, rows = read_csv(root / "lids_11.csv")
        conn.executemany("INSERT INTO property_street VALUES (?, ?)", rows)
        _, rows = read_csv(root / "lids_10.csv")
        conn.executemany("INSERT INTO road_street VALUES (?, ?)", rows)
        _, rows = read_csv(root / "names.csv")
        conn.executemany("INSERT INTO road_name VALUES (?, ?)", [(row[0], row[2]) for row in rows])
        _, rows = read_csv(root / "directory.csv")
        conn.executemany("INSERT INTO directory VALUES (?, ?)",
                         [(row[0].replace(" ", ""), row[3]) for row in rows])
        property_postcode_count = conn.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT uprn,postcode_norm FROM property_postcode)").fetchone()[0]
        property_street_count = conn.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT uprn,usrn FROM property_street)").fetchone()[0]
        property_totals = dict(conn.execute(
            "SELECT postcode_norm,COUNT(DISTINCT uprn) FROM property_postcode GROUP BY postcode_norm"))
        votes = list(conn.execute("""
            WITH postcodes AS (SELECT DISTINCT uprn,postcode_norm FROM property_postcode),
                 streets AS (SELECT DISTINCT uprn,usrn FROM property_street),
                 unique_postcodes AS (SELECT uprn FROM postcodes GROUP BY uprn HAVING COUNT(*)=1),
                 unique_streets AS (SELECT uprn FROM streets GROUP BY uprn HAVING COUNT(*)=1)
            SELECT p.postcode_norm,n.street_name,s.usrn,COUNT(DISTINCT p.uprn)
            FROM postcodes p JOIN unique_postcodes up USING(uprn)
            JOIN streets s USING(uprn) JOIN unique_streets us USING(uprn)
            JOIN road_street r USING(usrn) JOIN road_name n USING(toid)
            JOIN directory d USING(postcode_norm)
            WHERE d.terminated_ym='' AND n.street_name <> 'A390'
            GROUP BY p.postcode_norm,n.street_name,s.usrn
        """))
    return property_postcode_count, property_street_count, property_totals, votes


def expected_votes(streets):
    return sorted((postcode_norm, name, usrn, property_count)
                  for postcode_norm, rows in streets.items()
                  for name, usrn, property_count, _ in rows)


class FixtureExpectationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="v4-independent-reference-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "golden"
        self.assertEqual(generate_reference(self.root), "12 26 25 8")

    def test_preserved_fixture_bytes_and_distinct_memberships_match_reviewed_expectations(self):
        lock = json.loads((self.root / "lock.json").read_text())
        members = [member for source in lock["inputs"] for member in source["files"]]
        self.assertEqual(len(members), 8)
        for member in members:
            raw = (self.root / member["member"]).read_bytes()
            header, rows = read_csv(self.root / member["member"])
            with self.subTest(member=member["member"]):
                self.assertEqual((len(raw), hashlib.sha256(raw).hexdigest(), header, len(rows)),
                                 (member["bytes"], member["sha256"], member["header"], member["records"]))
        property_postcode_count, property_street_count, totals, votes = reference_memberships(self.root)
        self.assertEqual((property_postcode_count, property_street_count), (26, 25))
        self.assertEqual(totals, {key: value for key, value in GOLDEN_PROPERTY_TOTALS.items() if value})
        self.assertEqual(sorted(votes), expected_votes(GOLDEN_STREETS))
        for rows in GOLDEN_STREETS.values():
            self.assertEqual(sum(Decimal(row[3]) for row in rows), Decimal("1.0000"))

    def test_property_under_two_current_postcodes_changes_both_denominators_and_support(self):
        path = self.root / "part02.csv"
        header, rows = read_csv(path)
        write_csv(path, header, rows + [["1", "LN1 1AB"]])
        assignments, street_links, totals, votes = reference_memberships(self.root)
        self.assertEqual((assignments, street_links), (27, 25))
        self.assertEqual((totals["LN11AA"], totals["LN11AB"]), (14, 4))
        changed = {**GOLDEN_STREETS, "LN11AA": [("West Parade", 101, 12, "0.9231"),
                                                ("Park Street", 102, 1, "0.0769")]}
        self.assertEqual(sorted(votes), expected_votes(changed))
        named_totals = defaultdict(int)
        for postcode_norm, _, _, property_count in votes:
            named_totals[postcode_norm] += property_count
        self.assertEqual((named_totals["LN11AA"], named_totals["LN11AB"]), (13, 3))
        write_csv(path, header, rows)
        self.assertEqual(sorted(reference_memberships(self.root)[3]), expected_votes(GOLDEN_STREETS))

    def test_changed_street_identity_keeps_counts_ranks_and_shares_but_changes_bytes(self):
        path = self.root / "lids_11.csv"
        original = path.read_bytes()
        header, rows = read_csv(path)
        for row in rows:
            if row[0] in ("15", "16", "17"):
                self.assertEqual(row[1], "103")
                row[1] = "102"
        write_csv(path, header, rows)
        changed = path.read_bytes()
        self.assertEqual((len(original), len(changed)), (198, 198))
        self.assertEqual(hashlib.sha256(original).hexdigest()[:12], "b04343afaec1")
        self.assertEqual(hashlib.sha256(changed).hexdigest()[:12], "0096b496ea2f")
        assignments, street_links, _, votes = reference_memberships(self.root)
        self.assertEqual((assignments, street_links), (26, 25))
        expected = {**GOLDEN_STREETS, "LN11AB": [("Park Street", 102, 3, "1.0000")]}
        self.assertEqual(sorted(votes), expected_votes(expected))
        path.write_bytes(original)
        self.assertEqual(sorted(reference_memberships(self.root)[3]), expected_votes(GOLDEN_STREETS))


class ResolutionAcceptanceTests(unittest.TestCase):
    """Independent read-boundary oracles; they never activate fixture data."""

    def metadata(self, *, complete_absence=False):
        from pipeline.v4 import canonical as canonical
        from pipeline.v4.capabilities import fixture_capabilities
        capabilities = fixture_capabilities({"profile": "fixture", "scope": {"kind": "fixture", "complete": True},
            "policy": {}, "as_of": "2026-11-30"}, coverage_evidence_digest="a" * 64)
        if complete_absence:
            # A pure national-complete oracle, never an executable fixture lock.
            capabilities["profile"] = "gb_open"
            capabilities["scope"]["kind"] = "national"
            next(row for row in capabilities["domains"] if row["domain"] == "STANDARD")["absence_claims"] = True
        release_id = "b" * 64
        state = {"schema": "v4.active-state/1", "environment": "lab", "generation": 1, "availability": "available",
                 "active_release_id": release_id, "dataset_version": "v4_" + release_id[:24],
                 "capability_digest": canonical.canonical_digest(capabilities), "verification_receipt_id": "c" * 64,
                 "effective_policy_digest": "d" * 64, "health": "healthy", "eligibility": "eligible",
                 "reason_codes": [], "revocation_receipt_id": None}
        return {"state": state, "capabilities": capabilities, "policy_validated": True}

    @staticmethod
    def row():
        return {"postcode": "LN1 1AB", "directory_status": "active", "territory": "ENG", "street_state": "suggested",
                "decision": "offer", "reason_codes": [], "streets": [{"rank": 1, "name": "St Peter's Road", "usrn": "103",
                "confidence": "medium", "support_share": "1.0000"}]}

    def test_invalid_and_bt_inputs_do_not_read_metadata_or_membership(self):
        from pipeline.v4.resolver import resolve_postcode
        def forbidden(*arguments):
            self.fail("Routing must precede both metadata and membership reads")
        for value in (None, 123, "LN1_1AB", "ＬＮ１１ＡＢ", "LN1\t1AB", "A" * 33):
            with self.subTest(value=value):
                result = resolve_postcode(value, read_metadata=forbidden, read_row=forbidden)
                self.assertEqual((result["result"], result["reason_codes"], result["dataset_version"]),
                                 ("invalid_format", ["invalid_format"], None))
        responses = [resolve_postcode(value, read_metadata=forbidden, read_row=forbidden)
                     for value in ("bt1 1aa", " BT99 9ZZ ")]
        self.assertEqual(responses[0], responses[1])
        self.assertEqual(responses[0], {"schema": "v4.resolution/1", "result": "unsupported", "postcode": None,
            "directory_status": None, "territory": None, "street_state": None, "decision": "manual", "streets": [],
            "reason_codes": ["unsupported_territory"], "dataset_version": None})

    def test_fixture_absence_complete_oracle_absence_and_unavailable_state_are_distinct(self):
        from pipeline.v4.resolver import resolve_postcode
        fixture = self.metadata()
        complete = self.metadata(complete_absence=True)
        incomplete = resolve_postcode("LN1 1AZ", read_metadata=lambda: fixture, read_row=lambda *_: None)
        unknown = resolve_postcode("LN1 1AZ", read_metadata=lambda: complete, read_row=lambda *_: None)
        self.assertEqual((incomplete["result"], incomplete["reason_codes"]), ("incomplete", ["incomplete_coverage"]))
        self.assertEqual((unknown["result"], unknown["reason_codes"]), ("unknown", ["not_in_release"]))
        fixture["state"]["health"] = "unknown"
        unavailable = resolve_postcode("LN1 1AZ", read_metadata=lambda: fixture,
                                       read_row=lambda *_: self.fail("Unavailable metadata must not query membership"))
        self.assertEqual((unavailable["result"], unavailable["reason_codes"], unavailable["dataset_version"]),
                         ("unavailable", ["lookup_unavailable"], None))

    def test_one_rounded_zero_share_does_not_remove_a_positive_score_candidate(self):
        from pipeline.v4.resolver import resolve_postcode
        row = self.row()
        row.update(street_state="ambiguous", reason_codes=["multiple_streets"])
        row["streets"].append({"rank": 2, "name": "Rare Street", "usrn": "102", "confidence": "medium", "support_share": "0.0000"})
        result = resolve_postcode("LN1 1AB", read_metadata=self.metadata, read_row=lambda *_: row)
        self.assertEqual(result["result"], "available")
        self.assertEqual(result["streets"], row["streets"])
        self.assertEqual(result["decision"], "offer")

    def test_two_visible_choices_cannot_be_labelled_suggested(self):
        from pipeline.v4.resolver import resolve_postcode
        row = self.row()
        row["streets"][0]["support_share"] = "0.5000"
        row["streets"].append({"rank": 2, "name": "Park Street", "usrn": "102", "confidence": "medium", "support_share": "0.5000"})
        result = resolve_postcode("LN1 1AB", read_metadata=self.metadata, read_row=lambda *_: row)
        self.assertEqual((result["result"], result["reason_codes"]), ("unavailable", ["lookup_unavailable"]))


@unittest.skipUnless(os.environ.get("V4_TEST_POSTGRES_BIN"),
                     "Set V4_TEST_POSTGRES_BIN for owned PostgreSQL M2 acceptance")
class PostgresAcceptanceTests(unittest.TestCase):
    """Real commands and literal answers; only setup uses shared fixture helpers."""

    @classmethod
    def setUpClass(cls):
        import harness
        cls.stack = ExitStack()
        cls.addClassCleanup(cls.stack.close)
        cls.lab = cls.stack.enter_context(harness.postgres(Path(os.environ["V4_TEST_POSTGRES_BIN"])))
        cls.checkout = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="v4-m2-independent-")
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name).resolve()

    def command(self, case, command, *arguments, expected_exit=0):
        installed = os.environ.get("V4_INSTALLED_CLI")
        executable = [installed] if installed else [sys.executable, "-m", "pipeline.cli"]
        environment = {key: value for key, value in os.environ.items()
                       if not key.startswith(("PG", "PIPELINE_", "POSTCODES_", "PYTHON"))}
        if not installed:
            environment["PYTHONPATH"] = str(ROOT / "pipeline/src")
        result = subprocess.run([*executable, "--dsn", case["dsn"], "v4", command,
                                 "--environment", "lab", "--root", str(case["root"]), *map(str, arguments)],
                                cwd="/tmp", env=environment, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.stderr, "", result.stderr)
        self.assertEqual(result.returncode, expected_exit, result.stdout)
        document = json.loads(result.stdout)
        self.assertEqual(document["schema"], "v4.command/1")
        if command not in ("build", "inspect") or expected_exit:
            self.assertIsNone(document["release_id"])
        return document

    def fixture(self, name):
        import harness
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import make_request
        from pipeline.v4.store import engine_fingerprint

        root = self.base / name
        generate_fixture(root)
        reference = self.base / (name + "-source-reference")
        self.assertEqual(generate_reference(reference), "12 26 25 8")
        generated_members = {path.name: path.read_bytes() for path in (root / "inputs").glob("*.csv")}
        self.assertEqual(generated_members, {path.name: path.read_bytes() for path in reference.glob("*.csv")})
        database = "acceptance_" + os.urandom(10).hex()
        with psycopg.connect(self.lab["dsn"], autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
        dsn = make_conninfo(**{**conninfo_to_dict(self.lab["dsn"]), "dbname": database})
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION postgis")
            fingerprint = engine_fingerprint(conn)
        harness.designate(root, self.lab, database)
        case = {"root": root, "dsn": dsn, "engine_fingerprint": fingerprint}
        self.command(case, "migrate", "--checkout", self.checkout)
        case["request"] = make_request(root, engine_fingerprint=fingerprint)
        return case

    def resolve(self, case, name, *, refresh=False, request=None, expected_exit=0):
        from pipeline.v4.fixtures.request import refresh_request
        if request is None:
            request = refresh_request(case["root"], engine_fingerprint=case["engine_fingerprint"]) if refresh else case["request"]
        spec = case["root"] / (name + "-request.json")
        spec.write_text(json.dumps(request), encoding="utf-8")
        destination = case["root"] / (name + "-resolved.json")
        document = self.command(case, "lock", "--spec", spec, "--out", destination, expected_exit=expected_exit)
        if expected_exit:
            self.assertFalse(destination.exists())
            return document
        lock = json.loads(destination.read_text())
        self.register_grants(case, lock["grants"])
        return destination, lock

    def register_grants(self, case, grants):
        import psycopg
        from psycopg.types.json import Jsonb
        from pipeline.v4.canonical import canonical_digest
        from pipeline.v4.registry import grant_scope
        with psycopg.connect(case["dsn"]) as conn:
            for grant in grants:
                digest = canonical_digest(grant)
                conn.execute("""INSERT INTO v4_meta.grant_record
                    (grant_id,revision,scope,purposes,territories,effective_from,effective_to,decision,terms_digest,reviewer,record,grant_digest)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (grant["id"], grant["revision"], Jsonb(grant_scope(grant)), Jsonb(grant["purposes"]),
                     grant["territories"], grant["valid_from"], grant["valid_until"], grant["decision"],
                     grant["terms_sha256"], grant["reviewer"], Jsonb(grant), digest))
                conn.execute("""INSERT INTO v4_meta.grant_current VALUES (%s,%s,%s)
                    ON CONFLICT(grant_id) DO UPDATE SET revision=EXCLUDED.revision,grant_digest=EXCLUDED.grant_digest""",
                    (grant["id"], grant["revision"], digest))

    def build(self, case, lock_path, *, workers=1, rebuild=False, expected_exit=0):
        arguments = ["--lock", lock_path, "--checkout", self.checkout, "--workers", workers]
        if rebuild:
            arguments.append("--rebuild")
        document = self.command(case, "build", *arguments, expected_exit=expected_exit)
        if expected_exit:
            return document
        result = document["result"]
        self.assertFalse(result["published"])
        self.assertEqual(document["run_id"], result["run_id"])
        self.assertEqual(document["release_id"], result["release_id"])
        self.assertRegex(result["release_id"], r"^[0-9a-f]{64}$")
        self.assertEqual(result["dataset_version"], "v4_" + result["release_id"][:24])
        return result

    def rows(self, case, outputs, relation):
        import psycopg
        from psycopg import sql
        from psycopg.rows import dict_row
        handle = outputs[relation]
        with psycopg.connect(case["dsn"], row_factory=dict_row) as conn:
            return conn.execute(sql.SQL("SELECT * FROM {}.{}").format(
                sql.Identifier(handle["table_schema"]), sql.Identifier(handle["table_name"]))).fetchall()

    @staticmethod
    def node(result, stage):
        return next(node for node in result["nodes"] if node["stage"] == stage)

    def answers(self, case, result):
        return {relation: sorted((json.dumps(row, sort_keys=True, default=str) for row in
                                  self.rows(case, result["outputs"], relation)))
                for relation in ("directory", "street")}

    def retain_fixture_evidence(self, case, result, scenario):
        """Keep comparable rows from these invented examples before the lab closes."""
        evidence = os.environ.get("V4_EVIDENCE")
        if not evidence:
            return
        import psycopg
        from pipeline.v4 import materialization
        from pipeline.v4.identity import ordered_relation_chunks

        root = Path(evidence)
        destination = root / "fixture-rows" / scenario
        destination.mkdir(parents=True, exist_ok=True)
        # Build and physical copy IDs can differ by platform. Retain them
        # separately from the actual answers, source IDs and parent links.
        receipts = root / "fixture-builds"
        receipts.mkdir(exist_ok=True)
        (receipts / f"{scenario}.json").write_text(json.dumps(result, sort_keys=True) + "\n")

        outputs = dict(result["outputs"])
        for stage, relation in (("E", "postcode_evidence"), ("R", "postcode_decision"), ("S", "spatial")):
            outputs[relation] = self.node(result, stage)["outputs"][relation]
        with psycopg.connect(case["dsn"]) as conn:
            for relation, handle in outputs.items():
                schema = materialization.bundle()["relations"][relation]
                table = handle["table_schema"], handle["table_name"]
                digest = hashlib.sha256()
                with conn.cursor(name="fixture_rows") as cursor, (destination / f"{relation}.rows").open("wb") as stream:
                    cursor.itersize = 512
                    cursor.execute(materialization.ordered_select(relation, table))
                    rows = materialization._validated_rows(relation, schema, cursor)
                    for chunk in ordered_relation_chunks(schema, rows):
                        stream.write(chunk)
                        digest.update(chunk)
                self.assertEqual(digest.hexdigest(), handle["semantic_sha256"], (scenario, relation))

    def assert_answers(self, case, result, *, streets=None, decisions=None, property_totals=None):
        streets = GOLDEN_STREETS if streets is None else streets
        decisions = GOLDEN_DECISIONS if decisions is None else decisions
        property_totals = GOLDEN_PROPERTY_TOTALS if property_totals is None else property_totals
        directory_rows = self.rows(case, result["outputs"], "directory")
        street_rows = self.rows(case, result["outputs"], "street")
        self.assertEqual(len(directory_rows), 12)
        self.assertEqual(sum(row["status"] == "active" for row in directory_rows), 11)
        self.assertEqual(sum(row["status"] == "active" and row["territory"] in ("ENG", "WLS", "SCT")
                             for row in directory_rows), 8)
        self.assertEqual(sum(bool(row["streets_json"]) and row["status"] == "active" and
                             row["territory"] in ("ENG", "WLS", "SCT") for row in directory_rows), len(streets))
        self.assertEqual(len(street_rows), sum(len(rows) for rows in streets.values()))
        self.assertEqual(sum(row["multi_street"] for row in directory_rows),
                         sum(len(rows) > 1 for rows in streets.values()))
        self.assertFalse(any(row["decision"] == "prefill" for row in directory_rows))
        by_postcode = defaultdict(list)
        for row in street_rows:
            by_postcode[row["postcode_norm"]].append(row)
        for row in directory_rows:
            postcode_norm = row["postcode_norm"]
            with self.subTest(postcode_norm=postcode_norm):
                self.assertEqual(row["postcode"], postcode_norm[:-3] + " " + postcode_norm[-3:])
                self.assertEqual((row["street_state"], row["decision"], row["reason_codes"]), decisions[postcode_norm])
                expected = streets.get(postcode_norm, [])
                actual = sorted(by_postcode.get(postcode_norm, []), key=lambda value: value["rank"])
                self.assertEqual([(value["street_name"], value["usrn"], value["property_count"], str(value["support_share"]))
                                  for value in actual], expected)
                self.assertEqual([value["rank"] for value in actual], list(range(1, len(expected) + 1)))
                self.assertEqual(row["multi_street"], len(expected) > 1)
                for value in actual:
                    self.assertEqual((value["confidence"], value["evidence_class"], value["independent_site_count"]),
                                     ("medium", "property", 0))
                    self.assertEqual(Decimal(str(value["frequency_score"])), Decimal(value["property_count"]))
                self.assertEqual(row["streets_json"], [{"rank": value["rank"], "name": value["street_name"],
                    "usrn": str(value["usrn"]) if value["usrn"] is not None else None,
                    "confidence": value["confidence"], "support_share": str(value["support_share"])} for value in actual])
                if postcode_norm.startswith(("GY", "JE", "IM")):
                    self.assertEqual((row["lat"], row["lon"], row["easting"], row["northing"]), (None, None, None, None))
                    self.assertFalse(row["street_enrichment_available"])
                self.assertIsNone(row["post_town"])
                self.assertIsNone(row["locality"])
        ranked = self.node(result, "R")
        for row in self.rows(case, ranked["outputs"], "postcode_decision"):
            postcode_norm = row["postcode_norm"]
            named_total = sum(value[2] for value in streets.get(postcode_norm, []))
            self.assertEqual((row["property_total"], row["named_property_total"], row["unresolved_property_total"]),
                             (property_totals[postcode_norm], named_total, property_totals[postcode_norm] - named_total))

    def assert_unpublished(self, case):
        import psycopg
        with psycopg.connect(case["dsn"]) as conn:
            self.assertEqual(conn.execute("SELECT availability,active_release_id FROM api_v4.release_status").fetchall(),
                             [("unavailable", None)])
            self.assertEqual(conn.execute("SELECT count(*) FROM api_v4.postcode_lookup").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT count(*) FROM api_v4.postcode_street_lookup").fetchone()[0], 0)

    def assert_lineage(self, case, result, lock):
        """Reconstruct hashes/parent closure independently of engine validators."""
        def digest(value):
            return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                              separators=(",", ":")).encode("utf-8")).hexdigest()
        lineage = self.rows(case, result["outputs"], "lineage")
        self.assertEqual(len({row["record_id"] for row in lineage}), len(lineage))
        evidence = {row["subject_id"]: row for row in lineage if row["kind"] == "evidence"}
        self.assertTrue(evidence)
        parents = defaultdict(list)
        for row in lineage:
            self.assertEqual(row["record_id"], digest({"schema": "v4.lineage-record/1",
                             **{field: value for field, value in row.items() if field != "record_id"}}))
            if row["kind"] == "parent":
                self.assertIn(row["subject_id"], evidence)
                self.assertEqual(len(row["parent_ids"]), 1)
                self.assertIn(row["parent_ids"][0], evidence)
                parents[row["subject_id"]].append({"role": row["parent_role"],
                                                   "parent_evidence_id": row["parent_ids"][0]})
        grants = {grant["id"]: digest(grant) for grant in lock["grants"]}
        inputs = {item["input_id"]: item for item in lock["inputs"]}
        native_rows = {}
        for input_id, item in inputs.items():
            with (case["root"] / item["acquisition"]["path"]).open(encoding="utf-8", newline="") as stream:
                for row_number, row in enumerate(csv.DictReader(stream), 1):
                    native_rows[(input_id, "row:" + str(row_number))] = row
        seen_source_rows = set()
        visited, visiting = set(), set()
        def visit(identifier):
            self.assertNotIn(identifier, visiting, "A provenance cycle was admitted")
            if identifier in visited:
                return
            visiting.add(identifier)
            row = evidence[identifier]
            edges = sorted(parents[identifier], key=lambda parent: (parent["role"].encode("utf-8"), parent["parent_evidence_id"]))
            self.assertEqual(len(edges), len({(parent["role"], parent["parent_evidence_id"]) for parent in edges}))
            self.assertEqual(row["parent_ids"], sorted({parent["parent_evidence_id"] for parent in edges}))
            claim = {"schema": "v4.evidence/1", "input_id": row["input_id"], "source_record": row["source_record"],
                     "method": row["method"], "grant_digests": row["grant_digests"], "parents": edges, "facts": row["facts"]}
            self.assertEqual(identifier, digest(claim))
            if row["input_id"] is not None:
                self.assertEqual(edges, [])
                source_key = (row["input_id"], row["source_record"])
                self.assertIn(source_key, native_rows)
                seen_source_rows.add(source_key)
                self.assertEqual(row["facts"]["fields"]["native"], native_rows[source_key])
                item = inputs[row["input_id"]]
                self.assertEqual(row["grant_digests"], [grants[item["grant_id"]]])
                self.assertEqual(row["facts"]["layer"], item["envelope"]["layer"])
                self.assertIsNone(row["facts"]["feature_id"])
                native, typed = native_rows[source_key], row["facts"]["fields"]["typed"]
                if item["envelope"]["product"] == "nsul":
                    self.assertEqual(typed, {"uprn": int(native["UPRN"]), "postcode_norm": native["PCDS"].replace(" ", "").upper()})
                elif item["envelope"]["product"] == "lids_11":
                    self.assertEqual(typed, {"uprn": int(native["IDENTIFIER_1"]), "usrn": int(native["IDENTIFIER_2"])})
            else:
                self.assertTrue(edges)
                for parent in edges:
                    visit(parent["parent_evidence_id"])
                self.assertEqual(row["grant_digests"], sorted({grant for parent in edges for grant in
                                 evidence[parent["parent_evidence_id"]]["grant_digests"]}))
            visiting.remove(identifier)
            visited.add(identifier)
        for identifier in evidence:
            visit(identifier)
        self.assertEqual(seen_source_rows, set(native_rows), "Lawful duplicate/losing source evidence was lost")
        candidate_ids = {row["candidate_id"] for row in self.rows(case, result["outputs"], "street")}
        postcode_norms = {row["postcode_norm"] for row in self.rows(case, result["outputs"], "directory")}
        influenced_postcodes = set()
        excluded = []
        for row in lineage:
            if row["kind"] != "influence":
                continue
            self.assertEqual(len(row["parent_ids"]), 1)
            self.assertIn(row["parent_ids"][0], evidence)
            if row["subject_kind"] == "candidate":
                self.assertIn(row["subject_id"], candidate_ids)
            elif row["subject_kind"] == "postcode":
                self.assertIn(row["subject_id"], postcode_norms)
                influenced_postcodes.add(row["subject_id"])
            else:
                self.assertIn(row["subject_id"], evidence)
            if row["decision"] == "excluded":
                excluded.append(row)
        self.assertEqual(influenced_postcodes, postcode_norms)
        self.assertTrue(excluded, "Missing/route-only/terminated fixture evidence needs excluded influence records")

    def test_golden_answers_and_duplicate_links_match_with_one_and_two_workers(self):
        first = self.fixture("one-worker")
        first_path, first_lock = self.resolve(first, "original")
        one_worker = self.build(first, first_path, workers=1)
        self.assertEqual(len(one_worker["nodes"]), 17)
        self.assert_answers(first, one_worker)
        self.assert_lineage(first, one_worker, first_lock)
        self.retain_fixture_evidence(first, one_worker, "clean-1")
        # Independently retain the previous full-array identity oracle on this
        # small fixture, including the full descriptor and release claim.
        import psycopg
        from pipeline.v4.candidate import read_candidate
        from pipeline.v4.capabilities import fixture_capabilities
        from pipeline.v4.canonical import canonical_digest
        from pipeline.v4.identity import identity_digest
        lineage = sorted(self.rows(first, self.node(one_worker, "L")["outputs"], "lineage"),
                         key=lambda row: row["record_id"])
        expected_descriptor = fixture_capabilities(first_lock, coverage_evidence_digest=canonical_digest(lineage))
        with psycopg.connect(first["dsn"]) as conn:
            retained = read_candidate(conn, one_worker["release_id"])
        self.assertEqual(retained["capability_descriptor"], expected_descriptor)
        expected_claim = dict(retained["release_claim"], capability_digest=canonical_digest(expected_descriptor))
        self.assertEqual(identity_digest(expected_claim), one_worker["release_id"])
        property_outputs = self.node(one_worker, "U")["outputs"]
        self.assertEqual(len(self.rows(first, property_outputs, "property_postcode")), 26)
        self.assertEqual(len(self.rows(first, property_outputs, "property_street")), 25)
        second = self.fixture("two-workers")
        second_path, second_lock = self.resolve(second, "original")
        two_workers = self.build(second, second_path, workers=2)
        self.assert_answers(second, two_workers)
        self.assert_lineage(second, two_workers, second_lock)
        self.retain_fixture_evidence(second, two_workers, "clean-2")
        self.assertEqual(self.answers(first, one_worker), self.answers(second, two_workers))
        self.assertEqual([(node["node_key"], node["semantic_sha256"], node["lineage_sha256"])
                          for node in one_worker["nodes"]],
                         [(node["node_key"], node["semantic_sha256"], node["lineage_sha256"])
                          for node in two_workers["nodes"]])
        run_ids = {one_worker["run_id"]}
        for workers in (2, 1):
            with self.subTest(warm_workers=workers):
                repeated = self.build(first, first_path, workers=workers)
                self.assertNotIn(repeated["run_id"], run_ids)
                run_ids.add(repeated["run_id"])
                self.assertEqual(repeated["release_id"], one_worker["release_id"])
                self.assertEqual(self.answers(first, one_worker), self.answers(first, repeated))
                self.assertTrue(all(node["decision"] == "verified_reuse" for node in repeated["nodes"] if node["stage"] != "P"))
                self.retain_fixture_evidence(first, repeated, f"reuse-{workers}")
        self.assert_unpublished(first)
        self.assert_unpublished(second)

    def test_cross_postcode_conflict_warm_and_clean_builds_restore_both_answers(self):
        case = self.fixture("conflict-warm")
        original_path, _ = self.resolve(case, "original")
        original = self.build(case, original_path)
        member = case["root"] / "inputs/part02.csv"
        raw = member.read_bytes()
        header, rows = read_csv(member)
        write_csv(member, header, rows + [["1", "LN1 1AB"]])
        changed_path, _ = self.resolve(case, "conflicting", refresh=True)
        changed = self.build(case, changed_path, workers=2)
        streets = {**GOLDEN_STREETS, "LN11AA": [("West Parade", 101, 12, "0.9231"), ("Park Street", 102, 1, "0.0769")]}
        decisions = {**GOLDEN_DECISIONS,
                     "LN11AA": ("ambiguous", "offer", ["conflicting_evidence", "multiple_streets"]),
                     "LN11AB": ("ambiguous", "offer", ["conflicting_evidence"])}
        totals = {**GOLDEN_PROPERTY_TOTALS, "LN11AB": 4}
        self.assert_answers(case, changed, streets=streets, decisions=decisions, property_totals=totals)
        self.assertEqual(len(self.rows(case, self.node(changed, "U")["outputs"], "property_postcode")), 27)
        clean = self.fixture("conflict-clean")
        clean_member = clean["root"] / "inputs/part02.csv"
        write_csv(clean_member, header, rows + [["1", "LN1 1AB"]])
        clean_path, _ = self.resolve(clean, "conflicting", refresh=True)
        clean_result = self.build(clean, clean_path)
        self.assertEqual(self.answers(case, changed), self.answers(clean, clean_result))
        member.write_bytes(raw)
        restored_path, _ = self.resolve(case, "restored", refresh=True)
        restored = self.build(case, restored_path)
        self.assert_answers(case, restored)
        self.assertEqual(self.answers(case, original), self.answers(case, restored))

    def test_same_size_source_change_is_detected_and_new_lock_changes_actual_street_identity(self):
        case = self.fixture("identity-warm")
        original_path, original_lock = self.resolve(case, "original")
        original = self.build(case, original_path)
        member = case["root"] / "inputs/lids_11.csv"
        raw = member.read_bytes()
        metadata = member.stat()
        header, rows = read_csv(member)
        for row in rows:
            if row[0] in ("15", "16", "17"):
                row[1] = "102"
        write_csv(member, header, rows)
        os.utime(member, ns=(metadata.st_atime_ns, metadata.st_mtime_ns))
        self.assertEqual((member.stat().st_size, member.stat().st_mtime_ns), (metadata.st_size, metadata.st_mtime_ns))
        failure = self.command(case, "ingest", "--lock", original_path, "--checkout", self.checkout,
                               "--workers", 1, expected_exit=2)
        self.assertEqual(failure["error"]["code"], "input_digest_mismatch")
        changed_path, changed_lock = self.resolve(case, "changed", refresh=True)
        changed = self.build(case, changed_path, workers=2)
        streets = {**GOLDEN_STREETS, "LN11AB": [("Park Street", 102, 3, "1.0000")]}
        self.assert_answers(case, changed, streets=streets)
        self.assert_lineage(case, changed, changed_lock)
        self.retain_fixture_evidence(case, changed, "changed-link")
        original_input = next(item["input_id"] for item in original_lock["inputs"] if item["envelope"]["product"] == "lids_11")
        changed_input = next(item["input_id"] for item in changed_lock["inputs"] if item["envelope"]["product"] == "lids_11")
        self.assertNotEqual(original_input, changed_input)
        source_ids = {row["input_id"] for row in self.rows(case, changed["outputs"], "lineage") if row["input_id"] is not None}
        self.assertIn(changed_input, source_ids)
        self.assertNotIn(original_input, source_ids)
        clean = self.fixture("identity-clean")
        write_csv(clean["root"] / "inputs/lids_11.csv", header, rows)
        clean_path, _ = self.resolve(clean, "changed", refresh=True)
        clean_result = self.build(clean, clean_path)
        self.assertEqual(self.answers(case, changed), self.answers(clean, clean_result))
        member.write_bytes(raw)
        restored_path, _ = self.resolve(case, "restored", refresh=True)
        restored = self.build(case, restored_path)
        self.assert_answers(case, restored)
        self.assertEqual(self.answers(case, original), self.answers(case, restored))

    def test_reordered_source_rows_preserve_answers_but_change_source_position_lineage(self):
        case = self.fixture("source-order")
        original_path, _ = self.resolve(case, "original")
        original = self.build(case, original_path)
        for member in (case["root"] / "inputs").glob("*.csv"):
            header, rows = read_csv(member)
            write_csv(member, header, list(reversed(rows)))
        reversed_path, _ = self.resolve(case, "reversed", refresh=True)
        reversed_result = self.build(case, reversed_path, workers=2)
        self.assert_answers(case, reversed_result)
        self.retain_fixture_evidence(case, reversed_result, "reordered")
        self.assertEqual(self.answers(case, original), self.answers(case, reversed_result))
        self.assertNotEqual(self.node(original, "L")["lineage_sha256"], self.node(reversed_result, "L")["lineage_sha256"])
        self.assertNotEqual({row["input_id"] for row in self.rows(case, original["outputs"], "lineage")},
                            {row["input_id"] for row in self.rows(case, reversed_result["outputs"], "lineage")})

    def test_missing_link_and_conflicting_link_do_not_collapse_when_share_is_one(self):
        case = self.fixture("missing-and-conflicting")
        member = case["root"] / "inputs/lids_11.csv"
        header, original_rows = read_csv(member)
        for label, rows, decision, reasons in (
            ("missing", [row for row in original_rows if row[0] != "15"], "suggested", ["insufficient_evidence"]),
            ("conflicting", original_rows + [["15", "102"]], "ambiguous", ["conflicting_evidence"]),
        ):
            with self.subTest(case=label):
                write_csv(member, header, rows)
                lock_path, _ = self.resolve(case, label, refresh=True)
                result = self.build(case, lock_path)
                streets = {**GOLDEN_STREETS, "LN11AB": [("St Peter's Road", 103, 2, "1.0000")]}
                decisions = {**GOLDEN_DECISIONS, "LN11AB": (decision, "offer", reasons)}
                self.assert_answers(case, result, streets=streets, decisions=decisions)

    def test_incomplete_scope_withholds_streets_and_never_claims_complete_absence(self):
        case = self.fixture("incomplete")
        request = deepcopy(case["request"])
        request["scope"]["complete"] = False
        path, _ = self.resolve(case, "incomplete", request=request)
        result = self.build(case, path)
        directory_rows = self.rows(case, result["outputs"], "directory")
        self.assertEqual(self.rows(case, result["outputs"], "street"), [])
        for row in directory_rows:
            if row["status"] == "active" and row["territory"] in ("ENG", "WLS", "SCT"):
                self.assertEqual((row["street_state"], row["decision"], row["streets_json"],
                                  row["street_enrichment_available"], row["reason_codes"]),
                                 ("unavailable", "manual", [], False, ["incomplete_coverage"]))
        self.assertTrue(all(not row["absence_claims"] for row in self.rows(case, result["outputs"], "capabilities")))
        self.assert_unpublished(case)

    def test_excluded_bt_assignment_is_redacted_on_fresh_intake_and_verified_reuse(self):
        case = self.fixture("excluded-assignment")
        member = case["root"] / "inputs/part02.csv"
        header, rows = read_csv(member)
        write_csv(member, header, rows + [["1", "BT1 1AA"]])
        path, lock = self.resolve(case, "excluded", refresh=True)
        item = next(item for item in lock["inputs"] if item["acquisition"]["path"].endswith("part02.csv"))
        for workers in (1, 2):
            result = self.build(case, path, workers=workers)
            self.assert_answers(case, result)
            intake = next(node for node in result["nodes"] if node["role"] == "I:" + item["role"])
            exclusions = self.rows(case, intake["outputs"], "quarantine")
            self.assertEqual(exclusions, [{"input_id": item["input_id"], "source_record": "row:" + str(len(rows) + 1),
                "rule_id": "territory_excluded", "severity": "excluded", "count": 1, "diagnostic_reference": None}])
            self.assertEqual(len(self.rows(case, intake["outputs"], "source")), len(rows))
            persisted = [self.rows(case, node["outputs"], relation)
                         for node in result["nodes"] for relation in node["outputs"]]
            serialized = json.dumps(persisted, default=str)
            self.assertNotIn("BT1 1AA", serialized)
            self.assertNotIn("BT11AA", serialized)
            self.assertNotIn("BT1 1AA", json.dumps(result))
            if workers == 2:
                self.assertEqual(intake["decision"], "verified_reuse")
        self.assert_unpublished(case)

    def test_excluded_bt_open_name_is_redacted_without_changing_authorized_street_support(self):
        case = self.fixture("excluded-open-name")
        member = case["root"] / "inputs/names.csv"
        header, rows = read_csv(member)
        write_csv(member, header, rows + [["osgb101", "Named Road", "Alternative Lane", "BT1"]])
        path, lock = self.resolve(case, "excluded", refresh=True)
        item = next(item for item in lock["inputs"] if item["envelope"]["product"] == "os_open_names")
        for workers in (1, 2):
            result = self.build(case, path, workers=workers)
            intake = next(node for node in result["nodes"] if node["role"] == "I:" + item["role"])
            with self.subTest(workers=workers, boundary="exclusion-reconciliation"):
                self.assertEqual(self.rows(case, intake["outputs"], "quarantine"), [
                    {"input_id": item["input_id"], "source_record": "row:" + str(len(rows) + 1),
                     "rule_id": "territory_excluded", "severity": "excluded", "count": 1,
                     "diagnostic_reference": None}])
                self.assertEqual(len(self.rows(case, intake["outputs"], "source")), len(rows))
            with self.subTest(workers=workers, boundary="persisted-redaction"):
                persisted = [self.rows(case, node["outputs"], relation)
                             for node in result["nodes"] for relation in node["outputs"]]
                serialized = json.dumps({"outputs": persisted, "result": result}, default=str)
                self.assertFalse("Alternative Lane" in serialized or '"BT1"' in serialized,
                                 "Excluded Open Names content reached a persisted output or command result")
            with self.subTest(workers=workers, boundary="authorized-answers"):
                self.assert_answers(case, result)
            if workers == 2:
                self.assertEqual(intake["decision"], "verified_reuse")
        self.assert_unpublished(case)

    def test_known_retired_assignment_preserves_the_live_vote_and_historical_pair(self):
        case = self.fixture("retired-secondary-assignment")
        member = case["root"] / "inputs/part02.csv"
        header, rows = read_csv(member)
        write_csv(member, header, rows + [["15", "LN1 1AG"]])
        path, lock = self.resolve(case, "retired", refresh=True)
        result = self.build(case, path, workers=2)
        totals = {**GOLDEN_PROPERTY_TOTALS, "LN11AG": 2}
        self.assert_answers(case, result, property_totals=totals)
        pairs = self.rows(case, self.node(result, "U")["outputs"], "property_postcode")
        self.assertEqual(len(pairs), 27)
        self.assertEqual({row["postcode_norm"] for row in pairs if row["uprn"] == 15}, {"LN11AB", "LN11AG"})
        self.assert_lineage(case, result, lock)
        self.assert_unpublished(case)

    def test_inspect_retains_original_run_materializations_after_warm_and_rebuilt_runs(self):
        case = self.fixture("historical-inspection")
        path, _ = self.resolve(case, "original")
        original = self.build(case, path)
        expected = {node["role"]: {key: node[key] for key in
                    ("node_key", "materialization_id", "decision", "semantic_sha256", "lineage_sha256", "outputs")}
                    for node in original["nodes"]}
        for rebuild in (False, True):
            later = self.build(case, path, workers=2, rebuild=rebuild)
            self.assertNotEqual(later["run_id"], original["run_id"])
            inspected = self.command(case, "inspect", "--lock", path, "--run-id", original["run_id"])["result"]
            actual = {node["role"]: {key: node[key] for key in next(iter(expected.values()))}
                      for node in inspected["nodes"]}
            self.assertEqual(set(actual), set(expected))
            for role in expected:
                with self.subTest(rebuild=rebuild, role=role):
                    for field in expected[role]:
                        self.assertEqual(actual[role][field], expected[role][field], field)
            self.assertEqual(inspected["outputs"], original["outputs"])
            self.assertEqual(inspected["release_id"], original["release_id"])
        self.assert_unpublished(case)

    def test_inspection_checks_both_copies_when_only_inputs_were_rebuilt(self):
        import psycopg
        from psycopg import sql

        case = self.fixture("mixed-input-copies")
        path, _ = self.resolve(case, "original")
        original = self.build(case, path)
        # Replace the input tables but keep the downstream results. A warm
        # build now references two physical copies of each logical input.
        self.command(case, "ingest", "--lock", path, "--checkout", self.checkout, "--rebuild")
        warm = self.build(case, path, workers=2)
        old = next(node for node in original["nodes"] if node["stage"] == "I")
        new = next(node for node in warm["nodes"] if node["role"] == old["role"])
        self.assertEqual(new["node_key"], old["node_key"])
        self.assertNotEqual(new["materialization_id"], old["materialization_id"])
        self.assertEqual(self.node(warm, "L")["materialization_id"],
                         self.node(original, "L")["materialization_id"])
        args = ("inspect", "--lock", path, "--run-id", warm["run_id"])
        inspected = self.command(case, *args)["result"]
        reported = next(node for node in inspected["nodes"] if node["role"] == old["role"])
        self.assertEqual(reported["materialization_id"], new["materialization_id"])

        # Damage only the original ancestor. The valid replacement cannot
        # stand in for the exact input consumed by the retained build.
        source = old["outputs"]["source"]
        table = sql.Identifier(source["table_schema"], source["table_name"])
        with psycopg.connect(case["dsn"]) as conn:
            conn.execute(sql.SQL("ALTER TABLE {} DISABLE TRIGGER USER").format(table))
            conn.execute(sql.SQL("DELETE FROM {}").format(table))
            conn.execute(sql.SQL("ALTER TABLE {} ENABLE TRIGGER USER").format(table))
        refused = self.command(case, *args, expected_exit=4)
        self.assertEqual(refused["error"]["code"], "cache_integrity_mismatch")

    def test_invalid_cached_source_json_is_quarantined_as_stored_content_damage(self):
        import psycopg
        from psycopg import sql
        case = self.fixture("invalid-cached-source")
        path, _ = self.resolve(case, "original")
        original = self.build(case, path)
        intake = next(node for node in original["nodes"] if node["stage"] == "I")
        handle = intake["outputs"]["source"]
        qualified = sql.SQL("{}.{}").format(sql.Identifier(handle["table_schema"]), sql.Identifier(handle["table_name"]))
        with psycopg.connect(case["dsn"]) as conn:
            conn.execute(sql.SQL("ALTER TABLE {} DISABLE TRIGGER USER").format(qualified))
            conn.execute(sql.SQL("UPDATE {} SET fields=%s::jsonb WHERE row_number=1").format(qualified), ('{"bad":1.5}',))
            conn.execute(sql.SQL("ALTER TABLE {} ENABLE TRIGGER USER").format(qualified))
        failure = self.build(case, path, expected_exit=4)
        self.assertEqual(failure["error"]["code"], "cache_integrity_mismatch")
        self.assertNotIn("1.5", json.dumps(failure))
        with psycopg.connect(case["dsn"]) as conn:
            self.assertEqual(conn.execute("SELECT state FROM v4_meta.node_admission WHERE node_key=%s",
                                         (intake["node_key"],)).fetchone(), ("quarantined",))
            self.assertEqual(conn.execute("SELECT count(*) FROM v4_meta.materialization_incident WHERE node_key=%s AND code='cache_integrity_mismatch'",
                                         (intake["node_key"],)).fetchone()[0], 1)
        self.assert_unpublished(case)

    def test_territory_conflicts_and_unknown_country_fail_with_redacted_exact_codes(self):
        case = self.fixture("territory-refusal")
        member = case["root"] / "inputs/directory.csv"
        header, original_rows = read_csv(member)
        mutations = [("english-bt", "territory_prefix_country_conflict"),
                     ("impossible-island", "territory_prefix_country_conflict"),
                     ("unknown-country", "territory_country_unknown")]
        for label, code in mutations:
            rows = deepcopy(original_rows)
            if label == "english-bt":
                rows.append(["BT1 1AA", "E92000001", "202001", "", "", "", "9", "", ""])
            elif label == "impossible-island":
                next(row for row in rows if row[0] == "JE1 1AA")[1] = "M83000003"
            else:
                rows[0][1] = "PRIVATE_UNKNOWN_COUNTRY"
            write_csv(member, header, rows)
            path, _ = self.resolve(case, label, refresh=True)
            failure = self.build(case, path, expected_exit=2)
            self.assertEqual(failure["error"]["code"], code)
            self.assertNotIn("BT1 1AA", json.dumps(failure))
            self.assertNotIn("PRIVATE_UNKNOWN_COUNTRY", json.dumps(failure))
            self.assert_unpublished(case)

    def test_current_revocation_blocks_warm_reuse_and_expired_request_never_writes_a_lock(self):
        case = self.fixture("rights-refusal")
        path, lock = self.resolve(case, "original")
        original = self.build(case, path)
        revoked = deepcopy(lock["grants"])
        for grant in revoked:
            grant["revision"] += "-revoked"
            grant["decision"] = "revoked"
        self.register_grants(case, revoked)
        refused = self.command(case, "inspect", "--lock", path, "--run-id", original["run_id"], expected_exit=3)
        self.assertEqual(refused["error"]["code"], "grant_revoked")
        failure = self.build(case, path, expected_exit=3)
        self.assertEqual(failure["error"]["code"], "grant_revoked")
        self.assert_answers(case, original)
        expired_request = deepcopy(case["request"])
        for grant in expired_request["grants"]:
            grant["valid_from"] = "2020-01-01T00:00:00Z"
            grant["valid_until"] = "2020-01-02T00:00:00Z"
        failure = self.resolve(case, "expired", request=expired_request, expected_exit=3)
        self.assertEqual(failure["error"]["code"], "grant_expired")
        self.assert_unpublished(case)

    def test_corrupt_physical_output_refuses_reuse_and_explicit_rebuild_preserves_the_incident(self):
        import psycopg
        from psycopg import sql
        case = self.fixture("physical-corruption")
        path, _ = self.resolve(case, "original")
        original = self.build(case, path)
        original_answers = self.answers(case, original)
        handle = original["outputs"]["street"]
        qualified = sql.SQL("{}.{}").format(sql.Identifier(handle["table_schema"]), sql.Identifier(handle["table_name"]))
        with psycopg.connect(case["dsn"]) as conn:
            # Fault injection is confined to this owned, disposable lab table.
            conn.execute(sql.SQL("ALTER TABLE {} DISABLE TRIGGER USER").format(qualified))
            conn.execute(sql.SQL("UPDATE {} SET street_name=%s WHERE postcode_norm=%s").format(qualified),
                         ("CACHE_CORRUPTION_CANARY", "LN11AB"))
            conn.execute(sql.SQL("ALTER TABLE {} ENABLE TRIGGER USER").format(qualified))
        failure = self.build(case, path, expected_exit=4)
        self.assertEqual(failure["error"]["code"], "cache_integrity_mismatch")
        self.assertNotIn("CACHE_CORRUPTION_CANARY", json.dumps(failure))
        recovered = self.build(case, path, rebuild=True)
        self.assert_answers(case, recovered)
        self.retain_fixture_evidence(case, recovered, "recovered")
        self.assertEqual(self.answers(case, recovered), original_answers)
        self.assertNotEqual(recovered["outputs"]["street"]["table_name"], handle["table_name"])
        # A good replacement must never hide damage to the exact older copy.
        refused = self.command(case, "inspect", "--lock", path, "--run-id", original["run_id"], expected_exit=4)
        self.assertEqual(refused["error"]["code"], "cache_integrity_mismatch")
        self.assertNotIn("CACHE_CORRUPTION_CANARY", json.dumps(refused))
        self.assertEqual(self.node(original, "L")["semantic_sha256"], self.node(recovered, "L")["semantic_sha256"])
        self.assertEqual(self.node(original, "L")["lineage_sha256"], self.node(recovered, "L")["lineage_sha256"])
        with psycopg.connect(case["dsn"]) as conn:
            self.assertGreaterEqual(conn.execute("SELECT count(*) FROM v4_meta.materialization_incident WHERE code='cache_integrity_mismatch'").fetchone()[0], 1)
        self.assert_unpublished(case)


if __name__ == "__main__":
    unittest.main()
