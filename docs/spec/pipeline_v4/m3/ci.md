# Installed CLI and PostgreSQL CI

Owner: Ada; independent review: Quinn; lead: Alex. Tracks [issue #37](https://github.com/jamiethompson/postcod.es/issues/37), the CI prerequisite for [M3](https://github.com/jamiethompson/postcod.es/issues/19). Native-source audit [#36](https://github.com/jamiethompson/postcod.es/issues/36) is a separate gate. This workflow exercises existing offline synthetic fixtures; it provides no native-schema or national-performance evidence.

## One supported installation path

[Linux proof preparation and current limitations](../linux-install-proof.md)
tracks #62. The default remains macOS; manual `linux_proof=true` selects Linux
for that run using the same job and acceptance suite.

`.github/workflows/v4-installed.yml` runs on pull requests, pushes to `main` and manual dispatch. It uses the existing [M1 installer](../m1/registry-cli.md) and `scripts/v4_registry/harness.py`. GitHub currently documents `macos-15` as an arm64 standard runner; its Python manifest publishes the exact selected versions. Actions are pinned to full commit SHAs, Python is **3.15.0**, Unicode is **17.0.0**, and the existing macOS arm64 wheel hash lock fixes every Python runtime/build/test dependency. Python **3.14.0** is a download-only pip bootstrap. No native-data downloads, repository secrets or existing database credentials are used.

The installer checks the actual executing architecture. An official universal2 interpreter running as arm64 is valid; a macOS x86_64 process remains refused. The additional reviewed Linux x86-64
lock requires glibc 2.17 or newer; CPython implementation, exact patch version
and Unicode are checked explicitly before installation. It builds and installs the reviewed application wheel into a fresh isolated environment, retains the wheel and its SHA-256/size plus dependency-lock digest, then checks dependency closure, CLI help and packaged resources outside the checkout. Existing local installation commands still work; `--evidence-dir` adds optional receipts.

Homebrew installs PostgreSQL 18 and the geometry build dependencies. CI builds **PostGIS 3.6.2** from its upstream release archive, pinned to SHA-256 `d488089a64ee4060bce7dbba0291fcca358e7f7ac5230e2ee5b344e7485729c4`. The current rolling Homebrew PostGIS formula has moved to 3.7, so it is deliberately not used. Build options omit raster, topology, protobuf/vector-tile, SFCGAL, Tiger geocoder, address-standardizer and gettext features which this pipeline does not use; this does not omit geometry validation or spatial matching. The extension is installed only in the disposable CI runner's PostgreSQL tools, never into the developer's machine by the CI driver.

CI checks the supported PostgreSQL 18/PostGIS 3.6 families and captures the exact PostgreSQL/PostGIS/GEOS/PROJ fingerprint, native build logs/timing, Homebrew installed-package metadata, macOS runner image, Python and dependency versions. **The hosted macOS image and Homebrew native dependency closure are rolling, not byte-pinned.** This is a reproducible command, PostGIS source and Python dependency path, not a claim that every future host or candidate identity equals the M2 machine. Native environment changes remain explicit in the receipt and executable transform identities. Unsupported versions fail; they are never silently substituted.

Homebrew PostgreSQL server headers require the keg-only gettext headers even when PostGIS loader translations are disabled. The configure command therefore supplies gettext's explicit include and library paths. The first actual native build exposed this missing path; the same failure was reproduced in an isolated local source build before correcting the workflow.

The upstream source build uses serial `make`: its restore-tool SQL generation recurses into optional extensions and a local parallel build raced two writes to `topology.sql`. This is a toolchain build choice, independent of the pipeline's one/two-worker acceptance coverage.

The PostGIS CLI/tool prefix is inside the runner's temporary directory. PostgreSQL extension libraries, control and SQL files still use the explicitly selected `pg_config` directories, as required by the server; the default unrelated system tools prefix is not used.

Installation supplies the standard `MKDIR_P='/bin/mkdir -p'` make override because Homebrew PGXS otherwise resolves its directory-creation helper relative to the PostGIS extension subdirectory. This preserves upstream install targets and file permissions; no vendor source is patched.

References checked for this configuration: [GitHub standard runner labels](https://docs.github.com/en/actions/reference/runners/github-hosted-runners), [Python release manifest](https://github.com/actions/python-versions/blob/main/versions-manifest.json), [setup-python](https://github.com/actions/setup-python), [PostgreSQL formula](https://formulae.brew.sh/formula/postgresql@18), [current PostGIS formula](https://formulae.brew.sh/formula/postgis), [PostGIS source-build options](https://postgis.net/docs/postgis_installation.html), and the downloaded 3.6.2 archive's own `configure --help`. Its 16,287,110-byte archive matches the historical official Homebrew 3.6.2 formula digest.

## Acceptance and retained evidence

The CI driver starts outside the checkout and compares **all** installed `pipeline` module/resource bytes with the reviewed source, including detection of extra and missing files. Only repository-only `AGENTS.md` and generated bytecode are excluded. It verifies the actual installed console script and packaged dependency closure. The existing Python tests still import reviewed source modules for unit checks; their subprocess acceptance commands use the installed CLI, whose bytes were independently compared. No source `PYTHONPATH` is passed to CLI subprocesses.

The driver runs the preserved C0 validator followed by the complete suite:

```sh
"$V4_VENV/bin/python" "$REVIEWED_CHECKOUT/scripts/v4_registry/ci.py" \
  --postgres-bin "$POSTGRES_BIN" --evidence-dir "$CI_EVIDENCE"
```

Internally a fresh child interpreter invokes `pytest.main` with `tests pipeline/tests -q --durations=10 --junitxml=...`, with `V4_TEST_POSTGRES_BIN` and `V4_INSTALLED_CLI` selected explicitly. A small pytest reporting hook writes JSON counts and makes an empty suite, any test skip, failure or error fail CI. It uses pytest's actual reports, without requiring an XML parser just to enforce the skip gate. The job has a 90-minute timeout to accommodate complete 819-tile cold/failure/resume acceptance and cancels superseded runs of the same PR. Full git history is fetched because M0 tests inspect the pinned V3 baseline commit.

Every database is created by the existing owned harness in a fresh temporary directory, with UTF8/C locale, no TCP listener and an explicit private Unix socket. The harness strips inherited PostgreSQL environment settings and stops its own cluster in `finally`. It never accepts an arbitrary DSN or starts a Homebrew service. The runner VM is disposable if the job is forcibly interrupted.

The 14-day run artifact contains the built application wheel, install/dependency receipts, CLI help, C0 output, full pytest output, JUnit report and JSON counts, installed-file SHA-256 manifest, actual environment fingerprint and tested git commit. GitHub retains the job's setup log separately. Failed runs retain any evidence already written. Unit regressions specifically prove that missing/changed/extra package resources and real skipped/empty/failing pytest suites cannot produce a passing gate.

## Compare the same fixtures across platforms

Use a new evidence directory for each installation. The acceptance driver
creates its own `fixture-rows` and `fixture-builds` folders and refuses
existing copies. Its [regression tests](../../../../tests/test_v4_ci.py)
also check that a module skipped during test collection fails the job even
when another test passes.

Use the Mac and Linux artifacts for the same checkout. Confirm that both
`verification.json` files identify that commit and report successful runs
with zero skips. Keep both files, including the installed inventory, engine
fingerprint and environment details.

The [acceptance test](../../../../tests/test_v4_m2_acceptance.py) retains
the rows from seven invented examples when `V4_EVIDENCE` is set by the CI
driver. No extra build is needed. For each example, `fixture-rows` contains
eight ordered streams covering directory entries, streets, postcode evidence,
decisions, spatial checks, source history, capabilities and notices. Each
stream starts with the schema fingerprint. Subsequent lines are canonical
rows. The exporter checks the row count and hash of the complete stream
against the build receipt before the test passes. The driver separately
checks for exactly 56 stream files and seven matching receipt filenames.
This catches an export missing on both systems even when a directory
comparison shows no differences.

The [spatial boundary test](../../../../tests/test_v4_m2_transforms.py)
also runs on each platform. The two segments are 150 m and 150.0004 m
from the postcode point. Only the first is in range, despite their identical
rounded distances. Neither contributes a public street vote.

After unpacking the two artifacts into `mac` and `linux`, compare the files.

```sh
diff -ru mac/fixture-rows linux/fixture-rows
```

Expect 56 files on each side and no differences. An interrupted job may
leave partial files. Reject evidence from failed jobs or missing cases even
if both folders look alike. Compare each case with its
namesake. For instance, reordering input records changes the source positions
even when street choices agree. The cases cover clean and reused builds with
one and two workers, a changed street link, reordered inputs and recovery after
damage. The separate 819-tile test must still prove restart after interruption.

The `fixture-builds` folder preserves each run's own receipts. Build, release
and table identities can depend on the machine or execution. Keep those
differences visible and investigate any difference in the ordered streams,
including identifiers. This export only reads the invented test databases.
It uses a server cursor with a 512-row fetch size and writes each row as it
is checked. Ten times as many rows means ten times the stream writes, plus
the database's cost of ordering each relation.

## Verification status

Local and hosted validation results will be recorded against exact commits in the delivery PR. A local pass is not hosted evidence; issue #37 remains open until an actual hosted run passes or an external runner blocker is recorded explicitly with ownership. This change does not alter pipeline runtime semantics, contracts, source data or matching results. A changed engine installation may change engine-bound identities, as designed.
