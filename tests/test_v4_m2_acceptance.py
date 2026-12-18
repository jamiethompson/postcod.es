"""Independent M2 expectations from the preserved pack and reviewed mutations.

The reference checks below exercise invented CSVs and a small SQLite join, not
the V4 engine. PostgreSQL/installed-CLI acceptance is added at the same boundary
when the executable fixture request and executor are available.
"""
from collections import defaultdict
import csv
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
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
    with sqlite3.connect(":memory:") as conn:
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


if __name__ == "__main__":
    unittest.main()
