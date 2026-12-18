# 13 · Historic inputs and evidence

[Start](README.md) · [Baseline procedure](01-v3-baseline.md) · [Source adapters](04-sources.md) · [Verification](09-verification.md)

Reference revision `42a12f7adfa1141664b3cd34dc2ec313d816ae8e`. The [GB bundle](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/gb_core_bundle_manifest.json) identifies ingestion runs in a specific database. They will not exist in a fresh installation. Recover by validated content and rebuild the mapping of source names to local run IDs. Never paste historic UUIDs into an unrelated database.

## What the old figures establish

The February audit recorded 2,720,556 directory rows and 1,100,330 without a final street. On a shared denominator the arithmetic gives 1,620,226 with a match, 59.55% overall, 40.45% missing. The historic 29.57% missing claim does not reconcile. The run logged 2,717,137 candidate rows from the UPRN/USRN path alone and zero from passes 3 and 5. One postcode can have several candidates. Subsequent code changes invalidate any attempt to treat those results as the final branch's quality.

The [November 2025 NHS postcode guide](https://digital.nhs.uk/binaries/content/assets/website-assets/services/ods/user_guide.pdf) available during the earlier review had a matching total. This URL is mutable and served a later guide during handover. The 2025 figures here are transcribed from the earlier review. The earlier figures are preserved below as context. NHS directory statistics are a cross-check on scale. Establish membership directly from the actual ONSPD snapshot.

| Historical reconciliation | Count |
|---|---:|
| All rows, including special GIR entry | 2,720,556 |
| Terminated | 913,484 |
| Live BT | 50,094 |
| Live Crown Dependencies | 11,128 |
| Remaining, including special entry | 1,745,850 |
| Conditional minimum unmatched on that remaining population | 125,624 |

Even assigning all 1,620,226 recorded matches to that remaining population yields only an **upper bound of 92.8% for the historic scenario**. Current coverage, the number of genuine streetless addresses and correctness remain unknown. The GB active matcher excludes designated special records and therefore has its own denominator.

The [November 2026 guide, table 2](https://digital.nhs.uk/binaries/content/assets/website-assets/services/ods/user_guide.pdf#page=21) gives 3,299 GY, 3,211 JE and 4,583 IM live units, the same totals as the project’s November hosted-table checks. Do not blend the two vintages. Capture local digests for the guide and data used in each future run.

## Input set

Generated from the seven pinned [source manifests](https://github.com/jamiethompson/postcod.es/tree/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3) on 18 December 2026. Sizes are decimal bytes of the listed processed or extracted files. They exclude archives, indexes, WAL, query spill, intermediate data, backups and releases.

| Source | Version | Files | Bytes |
|---|---|---:|---:|
| [nsul](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/nsul_manifest.json) | NSUL_JUL_2025_EPOCH_119 | 11 | 12,864,469,613 |
| [onspd](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/onspd_manifest.json) | ONSPD_NOV_2025 | 1 | 1,448,136,855 |
| [os_open_lids](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/os_open_lids_manifest.json) | lids_2026_02 | 2 | 5,243,091,540 |
| [os_open_names](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/os_open_names_manifest.json) | opname_gb_202602 | 1 | 1,802,306,070 |
| [os_open_roads](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/os_open_roads_manifest.json) | oproad_gb_202510 | 1 | 2,133,966,848 |
| [os_open_uprn](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/os_open_uprn_manifest.json) | osopenuprn_202602 | 1 | 2,262,268,626 |
| [os_open_usrn](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/data/manifests/real_v3/os_open_usrn_manifest.json) | osopenusrn_202602 | 1 | 1,005,912,064 |
| **GB core** | Mixed releases | **18** | **26,760,151,616** |

### Member checksums

Paths below are relative to `data/source_files/real/` in the reference checkout. Some files are local transformations, including the combined Open Names CSV. The checksum is for that exact byte stream. A current download with the same product name cannot substitute for a historical file without a new lock.

| Member | Bytes | SHA-256 |
|---|---:|---|
| `nsul/Data/NSUL_JUL_2025_EE.csv` | 1,232,171,370 | `5751a9ec254c317203003dfea4a00ba6bbbf81fea51417edb042f97843bf43e9` |
| `nsul/Data/NSUL_JUL_2025_EM.csv` | 956,700,215 | `438f34adbc54438f44111c7bbdbb35be8bbc2283b787327cfae8190adb0c6bb5` |
| `nsul/Data/NSUL_JUL_2025_LN.csv` | 1,639,724,787 | `0c526371248ecebbef860325062c5b9b55a63f25c3cf0f911403f2e531ea456d` |
| `nsul/Data/NSUL_JUL_2025_NE.csv` | 538,777,804 | `e38300351fa95ebce52d59c11896af6496e7bf60c599a667c0598cae2f39cd62` |
| `nsul/Data/NSUL_JUL_2025_NW.csv` | 1,447,417,131 | `6f6ee1412d111844ae793de42951ae154a427426c4e9ce7ba29f34568f52ffe6` |
| `nsul/Data/NSUL_JUL_2025_SC.csv` | 1,185,165,031 | `11b326f012f4b3968373d4e9aa725b8064b9123c85ca6f5230529b0582eb8d3e` |
| `nsul/Data/NSUL_JUL_2025_SE.csv` | 1,753,125,936 | `e928ef90776c3faf05ec05f9ed1dbe2d8f010fcabcb4f7f0d3fe677c602e2d65` |
| `nsul/Data/NSUL_JUL_2025_SW.csv` | 1,185,083,958 | `f7fcb0edbf24fafbc193e1a732a51e6e8c28eefcffbc5a9e74b1c56357f96a3a` |
| `nsul/Data/NSUL_JUL_2025_WA.csv` | 664,426,866 | `dbdc2878aca7e61a21fbaaf9f6dc9b5b3b9294b842e2d5f564f9641fa1be39fe` |
| `nsul/Data/NSUL_JUL_2025_WM.csv` | 1,115,129,412 | `c3f0f7d515b271031f9e2568618dfb2187d4a73d75958700fb803f77751652a2` |
| `nsul/Data/NSUL_JUL_2025_YH.csv` | 1,146,747,103 | `9993542006b9b85967f07899a1b0006ebc6dd1d4dc788b8f0eb033efe64d1565` |
| `onspd/Data/ONSPD_NOV_2025_UK.csv` | 1,448,136,855 | `d4b54fc4c192495dcb33d4559f225237a46af7428edcb648b2fbb76bf4e9bfe8` |
| `lids/Road_TOID_Street_USRN_10.csv` | 181,488,324 | `54c03a54c7da5b3e8b13316b3f9357f34f562a57c7cd3d37dfbe2c4e17454462` |
| `lids/BLPU_UPRN_Street_USRN_11.csv` | 5,061,603,216 | `1243cd8fce256275491050071200c88d72fc1de2380593f3356f72bba5079fec` |
| `open_names/opname_gb_combined.csv` | 1,802,306,070 | `aefc8ad337e23f1ba7debab45243c2dc2302a4aa95ef7c86d80daaa65f535e05` |
| `open_roads/Data/oproad_gb.gpkg` | 2,133,966,848 | `25cfcf41ce89d49a1714798b25db93d4100b98ff0b07ec6debd20b602c01cc22` |
| `open_uprn/osopenuprn_202602.csv` | 2,262,268,626 | `69156b9fd66c9195dd23e0aa81f20136c0a55c408b27cd729fe79ed3d0afc911` |
| `open_usrn/osopenusrn_202602.gpkg` | 1,005,912,064 | `fdd6af3efa38ad116d4c7cf436291c4094f654d6f2aaeb218c7bdd862356828e` |

The optional normalised PPD input listed in the same folder is absent from the saved core bundle. It is excluded from V4. Do not restore it by habit. See [the rights matrix](03-rights.md).

## Verify a recovered set offline

After checking permissions, run this read-only Python block from the reference checkout. It checks just the 18 required members and reports the missing or changed ones. A successful digest proves file identity. Verify reuse rights and past processing separately.

```python
from pathlib import Path
from hashlib import file_digest
import json

root = Path.cwd().resolve()
base = root / "data/manifests/real_v3"
bundle = json.loads((base / "gb_core_bundle_manifest.json").read_text())
checked, errors, seen = 0, [], set()
for name in sorted(bundle["source_runs"]):
    m = json.loads((base / (name + "_manifest.json")).read_text())
    if m["source_name"] != name:
        raise ValueError(name)
    for f in m["files"]:
        p = (root / f["file_path"]).resolve()
        if not p.is_relative_to(root) or p in seen:
            raise ValueError("Unexpected path or duplicate member")
        seen.add(p)
        if not p.is_file() or p.stat().st_size != f["size_bytes"]:
            errors.append((name, p.name, "missing-or-size"))
            continue
        with p.open("rb") as stream:
            digest = file_digest(stream, "sha256").hexdigest()
        if digest != f["sha256"]:
            errors.append((name, p.name, "checksum"))
        else:
            checked += 1
print({"checked": checked, "problems": errors})
if checked != 18 or errors:
    raise SystemExit(1)
```

## Defects worth preserving as regression cases

| Evidence | What to encode |
|---|---|
| [PR 4](https://github.com/jamiethompson/postcod.es/pull/4) | The simulated name repair found 13 West Parade properties and one Park Street property for LN1 1NL, 37 Hilltop Close for LN6 9HG and 40 Mill Road for PE7 1SN. These are dated observations, never hard-coded truth. |
| [PR 5](https://github.com/jamiethompson/postcod.es/pull/5) | Evidence promotion must stay append-only and traceable. |
| [PR 6](https://github.com/jamiethompson/postcod.es/pull/6) | A matched geographic place is distinct from a postal town. |
| [PR 9](https://github.com/jamiethompson/postcod.es/pull/9) | Mixed row shapes need schema checks beyond the first row. |
| [V3 build implementation](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py) | Pass 8 uses fixed candidate weights even when pass 4 records distinct support. A score of 0.5 each for one candidate per street loses the 13-to-1 evidence. |

Do not count a domain, billing account, live endpoint, paid feed or deployed V3 database as part of the engineering baseline. Verify any real environment separately.
