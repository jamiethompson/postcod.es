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
