# Linux installed proof preparation (#62)

The default `v4-installed.yml` job remains macOS arm64. Manual dispatch with
`linux_proof` also runs Ubuntu 24.04 x86-64, using the same installer, installed
inventory checks, CLI/C0 checks and complete suite. Both print the ten slowest
tests; zero skips and failures remain required. This is preparation, not a
record of a passing Linux job or platform parity. Independent paired proof on
the integrated revision is still required before changing the default.

`install.py` selects one explicit wheel lock from the target interpreter's
platform and requires CPython 3.15.0 and Unicode 17.0.0. Linux uses the
manylinux 2.17 x86-64 wheel, requiring glibc; other architectures are rejected.
The Linux psycopg-binary 3.3.10 wheel SHA256 was checked against PyPI metadata
and independently calculated over downloaded bytes. All other locked artifacts
are the same universal wheels as macOS. Downloads still require hashes and
binary wheels; no source fallback is allowed. A CPython 3.14 bootstrap
`pip download --require-hashes --only-binary=:all:` resolved and verified all ten
Linux lock wheels with the explicit cp315/manylinux 2.17 target.
`tests/test_v4_ci.py` passed three tests and twelve subtests locally, covering
platform selection, strict runtime rejection, installed inventory and empty,
skipped, failed and successful suite outcomes.

The Linux job uses the PostgreSQL signed apt repository with a SHA256-pinned
signing key (fingerprint B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8), PostgreSQL
18 packages, and the same SHA256-pinned PostGIS 3.6.2 source as macOS. Exact
installed Debian versions are retained alongside the existing runtime receipt.
Package patch revisions, like Homebrew dependencies on macOS, are not frozen;
the driver still checks PostgreSQL 18 and PostGIS 3.6. The job installs only on
the disposable hosted runner and does not require Homebrew. No Linux hosted
run, case-sensitive filesystem result, memory measurement or ordered logical
output comparison has yet been recorded by this change.

Scale: installation downloads each locked artifact once and builds the package
once per job. Acceptance inventories each installed file once; the full fixture
suite runs once per platform without a new per-record pipeline path. Ten times
as many installed files means ten times as many inventory reads; no national
results are buffered by this change. The 26.76 GB/18 historical-file evidence,
roughly 43 million historical LIDS rows and 819 Names tiles remain distinct
workloads and do not establish national throughput. The complete existing
recovery suite remains enabled.
