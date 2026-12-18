# 12 · Synthetic acceptance pack

[Start](README.md) · [Matching rules](06-matching.md) · [Verify](09-verification.md) · [CLI](10-release.md)

Use this fixture before touching national data. It exercises the real transform and ranking contracts with **invented relationships**. Even when a string matches a real place or postcode, these rows make no geographical claim. Never ship them. Keep V3 smoke cases separate.

## Generate the inputs now

Save the following block as `make_golden.py` in a scratch directory. Run `python3 make_golden.py golden-1` with Python 3.11+ and a new destination. The only dependency is the standard library. The script creates CSVs and a resolved fixture lock relative to their root. It refuses to overwrite an existing directory. Commit the generator and automated checks with M2.

```python
import csv
import hashlib
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
root.mkdir(parents=True, exist_ok=False)
inputs = []

def write(source, role, header, rows, crs=None):
    path = root / (role + ".csv")
    with path.open("w", encoding="utf-8", newline="") as fp:
        out = csv.writer(fp, lineterminator="\n")
        out.writerow(header)
        for row in rows:
            assert len(row) == len(header)
            out.writerow(row)
    raw = path.read_bytes()
    member = dict(role=role, member=path.name, format="csv",
                  encoding="utf-8", header=header, bytes=len(raw),
                  sha256=hashlib.sha256(raw).hexdigest(), records=len(rows),
                  layer=None, crs=crs)
    record = next((x for x in inputs if x["source"] == source), None)
    if record is None:
        record = dict(source=source, release="synthetic-1",
                      coverage_date="2026-11-01",
                      retrieved_utc="2026-12-18T00:00:00Z",
                      origin="fixture://golden-1/" + source,
                      adapter="fixture-csv-v1", grant_id="fixture-local",
                      files=[])
        inputs.append(record)
    record["files"].append(member)

pcs = ["LN1 1A" + c for c in "ABDEFGHJN"]
directory = []
for i, pc in enumerate(pcs):
    point = [500000, 360000, 1] if i == 4 else ["", "", 9]
    directory.append([pc, "E92000001", "202001",
                      "202610" if i == 5 else "", *point, "", ""])
for pc, country in [("GY1 1AA","L93000001"), ("JE1 1AA","L93000001"),
                    ("IM1 1AA","M83000003")]:
    directory.append([pc, country, "202001", "", "", "", 9, "99.999999", "0"])
write("onspd", "directory",
      ["pcds","ctry26cd","dointr","doterm","east1m","north1m","osgrdind","lat","long"],
      directory, "EPSG:27700")
groups = [[101]*13 + [102], [103]*3, [104], [None], [], [101],
          [106], [101,102], [101,102,103]]
props, links = [], []
for pc, streets in zip(pcs, groups, strict=True):
    for usrn in streets:
        uprn = len(props) + 1
        props.append([uprn, pc])
        if usrn is not None:
            links.append([uprn, usrn])
write("nsul","part01",["UPRN","PCDS"], props[:14])
write("nsul","part02",["UPRN","PCDS"], props[14:] + [props[0]])
write("os_open_lids","lids_11",["IDENTIFIER_1","IDENTIFIER_2"], links+[links[0]])
names = {101:"West Parade", 102:"Park Street", 103:"St Peter's Road", 104:"A390"}
write("os_open_lids","lids_10",["IDENTIFIER_1","IDENTIFIER_2"],
      [["osgb"+str(u), u] for u in names])
write("os_open_usrn","streets",["usrn","street_type"],
      [[u,1] for u in [*names,106]])
write("os_open_names","names",["ID","LOCAL_TYPE","NAME1","POSTCODE_DISTRICT"],
      [["osgb"+str(u),"Named Road",name,"LN1"] for u,name in names.items()])
write("os_open_roads","roads",["id","road_name_toid","name_1","wkt"],
      [["s1","osgb101","West Parade","LINESTRING(500020 359990,500020 360010)"],
       ["s2","osgb104","A390","LINESTRING(500005 359990,500005 360010)"]],
      "EPSG:27700")
lock = dict(schema=1, profile="fixture", as_of="2026-11-30",
            scope={"kind":"fixture","id":"golden-1"},
            policy="fixture-only-v1", inputs=inputs)
(root / "lock.json").write_text(json.dumps(lock, sort_keys=True, indent=2)+"\n",
                                encoding="utf-8")
print(len(directory), len(props), len(links), sum(len(x["files"]) for x in inputs))
```

Expected printout is `12 26 25 8`. The test-only adapter reads the literal headers above. For this synthetic contract, the numeric street type is a placeholder, relationships are contemporary, the directory CRS applies to the grid columns only and blank paired lat/lon is allowed. The abbreviated Open Names rows indicate whole roads. Read line WKT with a declared SRID. No pilot inputs, extra sites or prefill certificate are present. Production readers must validate their full native schemas separately.

## Golden answers for r1

`support_share` is shown in rank order. Confirm the underlying identities, source members and rejection reasons as well as the pretty output.

| Input | Expected streets in order | Shares | State, decision and justification |
|---|---|---|---|
| `ln11aa` | West Parade, Park Street | 0.9286, 0.0714 | ambiguous, offer. 13 versus 1. Duplicate property in part02 and duplicate LIDS edge add zero votes. |
| `LN1 1AB` | St Peter's Road | 1.0000 | suggested, offer. Three properties. No certificate. Preserve the apostrophe and first token. |
| `LN1 1AD` | Empty | Empty | insufficient, manual. Route label only. |
| `LN1 1AE` | Empty | Empty | insufficient, manual. Property 19 has no street link. |
| `LN1 1AF` | Empty | Empty | insufficient, manual. No property. Private spatial QA finds West Parade at 20 m and excludes A390 at 5 m. |
| `LN1 1AG` | Empty | Empty | terminated, not_applicable, manual. Old property evidence cannot resurrect the postcode. |
| `LN1 1AH` | Empty | Empty | insufficient, manual. Street 106 has no permitted name. |
| `LN1 1AJ` | Park Street, West Parade | 0.5000, 0.5000 | ambiguous, offer. Stable tie. |
| `LN1 1AN` | Park Street, St Peter's Road, West Parade | 0.3334, 0.3333, 0.3333 | ambiguous, offer. Largest remainder, then rank. |
| `GY1 1AA`, `JE1 1AA`, `IM1 1AA` | Empty | Empty | active, unavailable, manual. GG, JE and IM respectively. All sentinel coordinates become null. |

Expect 12 lookup rows, 11 active, 8 active GB, 4 active GB with a displayed choice, 8 street rows, 3 multi-street keys, 0 prefills. Coverage on this deliberately difficult fixture is 4/8. It predicts nothing about national coverage. U holds 26 distinct property/postcode assignments, 25 distinct property/street pairs, including an unmatched-to-current-history link. Any ONSPD decision about terminated output is applied later.

## Mutate one condition per test

| Change | Assertion |
|---|---|
| Add a different date-valid street for property 1 | That property leaves named support. West Parade drops to 12. Denominator remains 14. Flag conflict. |
| Move property 15 from AB to AE in the next NSUL snapshot | Invalidate both postcodes. AB drops to 2, AE gains 1. Delta and clean answers agree. |
| Supply a permitted name for street 106 only | U stays a hit. AH acquires one suggestion. |
| Add 8 and 12 mapping one road to three identical segments | Support does not grow. An incompatible GUID release fails the pilot. |
| Set the AF quality to 6 or move the segment just past 150 m | No plausible spatial result. Test exactly 150 m separately. |
| Inject an English BT row, an island with an impossible country code or an expired grant | No production candidate. Record the relevant reason without leaking the row. |
| Add an independent site with a conflicting name for AB | Keep property result for selection, classify conflict, disable prefill. |
| Reorder inputs and rerun on one and two workers | Same semantic output. Check lineage against the new source positions separately. |
| Add two translated names for one street with explicit language metadata | Return one selectable identity. Verify the configured language preference and retained alias. |
| Change only the prefill policy | R and dependent steps change. All source, support and name artefacts are reused. |
| Fail mid-write, restart the database, corrupt one cache file, race two publishers | Exercise each fault separately. No partial reader-visible release. See [release drills](10-release.md). |

The reference generator is executable before V4 exists. These expected outcomes describe tests the developer must implement against the full pipeline. A checksum over fixture inputs alone cannot establish correctness.
