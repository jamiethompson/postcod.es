# Linux installed proof preparation (#62)

The default `v4-installed.yml` job remains macOS arm64. Manual dispatch with
`linux_proof=true` selects Ubuntu 24.04 x86-64 for that run instead, using the same installer, installed
inventory checks, CLI/C0 checks and complete suite. One shared workflow job owns setup, build, installation, testing and evidence
upload; only package setup and native configure paths depend on the runner.
Platform-specific concurrency groups allow the default PR macOS proof and a
manual Linux proof of the same head to coexist without cancelling each other.
Both print the ten slowest
tests; zero skips and failures remain required. This is preparation, not a
record of a passing Linux job or platform parity. Independent paired proof on
the integrated revision is still required before changing the default.

`install.py` selects one explicit wheel lock from the target interpreter's
platform and explicitly requires CPython 3.15.0 and Unicode 17.0.0. Linux uses the
manylinux 2.17 x86-64 wheel, requiring glibc 2.17 or newer; musl, unknown libc versions, PyPy and other
architectures are rejected before environment creation. Free-threaded CPython
is rejected because these locks contain cp315 wheels, not cp315t wheels.
The Linux psycopg-binary 3.3.10 wheel SHA256 was checked against PyPI metadata
and independently calculated over downloaded bytes. All other locked artifacts
are the same universal wheels as macOS. Downloads still require hashes and
binary wheels; no source fallback is allowed. A CPython 3.14 bootstrap
`pip download --require-hashes --only-binary=:all:` resolved and verified all ten
Linux lock wheels with the explicit cp315/manylinux 2.17 target.
`tests/test_v4_ci.py` passed three tests and seventeen subtests locally, covering
platform selection, strict runtime rejection, installed inventory and empty,
skipped, failed and successful suite outcomes.

The Linux job uses the PostgreSQL signed apt repository with a SHA256-pinned
signing key (fingerprint B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8), PostgreSQL
18 packages, and the same SHA256-pinned PostGIS 3.6.2 source as macOS. Exact
installed Debian versions are retained alongside the existing runtime receipt.
The Linux job uses a private apt source directory containing the image's
`ubuntu.sources` and the reviewed PGDG entry with a distinct signing-key path.
It does not read or replace the image's existing PGDG source configuration,
avoiding conflicting `Signed-By` settings. An image without `ubuntu.sources`
fails explicitly.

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

Static path review found no Homebrew or Darwin defaults in the tests. The owned
harness receives `V4_TEST_POSTGRES_BIN`, uses `/tmp` for short private sockets,
creates UTF8/C-locale clusters, and strips inherited PG settings. CLI fixture
subprocesses also use `/tmp`, available on both selected systems. The workflow
sets the bin directory explicitly on each platform; tests retain their existing
skip gates, and the acceptance driver rejects any resulting skip. This review
is not a substitute for execution on a case-sensitive Linux filesystem.
