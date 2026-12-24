# Testing the installed pipeline on Linux

[Issue #62](https://github.com/jamiethompson/postcod.es/issues/62) tracks the
comparison. The normal PR job uses macOS on Apple Silicon. To test the same
commit on Ubuntu 24.04 x86-64, select its branch in **V4 installed acceptance**
and enable `linux_proof` for a manual run. Check that both verification reports
record the same checkout. The jobs can run together without cancelling each other.

## What stays the same

Both jobs install the wheel, verify the installed files, run the CLI outside
the checkout, check the shared contracts and run the full suite. Any failed
or skipped test fails acceptance. The log includes the ten slowest tests.
The disposable database uses an explicit PostgreSQL tools directory, private
sockets, UTF-8 and the C locale.

A passing job on each system is the first check. Before changing the default,
compare ordered answers, street shares, reasons and full source history on
the same fixtures, including reuse and recovery. Keep both build fingerprints.
A different database build can give a different release identifier.

## What depends on the platform

The [installer](../../../scripts/v4_registry/install.py) checks CPython 3.15.0
and Unicode 17.0.0 before creating the environment. It selects one hash-locked
wheel list. Linux needs glibc 2.17 or later. Both locks use standard CPython
wheels, so free-threaded builds are unsupported.

The Linux job uses a separate list of Ubuntu and PostgreSQL package sources
to avoid clashes with the runner's existing configuration. It verifies the
PostgreSQL signing key against a pinned SHA-256 digest. Both systems build
the same hash-checked PostGIS 3.6.2 source and check PostgreSQL 18 and
PostGIS 3.6 at runtime. Keep the package versions in each job's artifacts
because system packages can change between runs.

## Evidence before the first hosted trial

All ten Linux wheels passed a download with hash verification. Only the
`psycopg-binary` wheel differs from the Mac set. The local
[CI tests](../../../tests/test_v4_ci.py) passed three tests and 17 subtests
covering platform selection, inventory and rejection of incomplete test runs.
Hosted Linux execution and comparison of actual answers are still pending.

Installation and inventory run once per job. Ten times as many package files
means ten times as many inventory reads. No new work runs per postcode.
The 819-tile recovery test stays in the suite. This trial makes no claim about
national throughput.
