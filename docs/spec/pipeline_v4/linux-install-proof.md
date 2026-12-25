# Testing the installed pipeline on Linux

[Issue #62](https://github.com/jamiethompson/postcod.es/issues/62) tracks the
comparison. The normal PR job uses Ubuntu 24.04 x86-64. For an exact pair,
run **V4 installed acceptance** twice on the same unchanged branch. Leave
`macos_proof` off for Ubuntu and enable it for Apple Silicon.
The jobs can run together. Confirm both checkout IDs in `verification.json`.
The automatic PR check uses a temporary merge. If comparing that check with
a branch run, keep both commit IDs and verify their Git trees separately.

## What stays the same

Both jobs install the wheel, verify the installed files, run the CLI outside
the checkout, check the shared contracts and run the full suite. Any failed
or skipped test fails acceptance. The log includes the ten slowest tests.
The disposable database uses an explicit PostgreSQL tools directory, private
sockets, UTF-8 and the C locale.

A passing job on each system is the first check. For a paired check,
compare ordered answers, street shares, reasons and full source history on
the same fixtures, including reuse and recovery. Keep both build fingerprints.
A different database build can give a different release identifier.

## What depends on the platform

The [installer](../../../scripts/v4_registry/install.py) and driver both
require final CPython 3.15.0 and Unicode 17.0.0. A release candidate can
have the same three version numbers, so they check the release level and
serial too. The installer selects one hash-locked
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

## Hosted installation trial on #64

The [Ubuntu x86-64 job](https://github.com/jamiethompson/postcod.es/actions/runs/51690283743)
checked out `1244386`. The [macOS arm64 job](https://github.com/jamiethompson/postcod.es/actions/runs/51690262139)
checked out GitHub's temporary merge `b10fb52`. Both point to the same Git
tree `625ddf41ab0fb846464bc4bc7ae389494b052308`. Each verified 77 installed
files and passed 335 tests and 1,178 subtests with zero failures or skips.
The test suite took 684.36 seconds on Linux and 614.44 seconds on macOS.
Each ran once on a separate runner. This is installation evidence only.

The trial predates the combined native input changes and the
[ordered fixture comparison](m3/ci.md#compare-the-same-fixtures-across-platforms).
The combined verification below includes those changes.

Installation and inventory run once per job. Ten times as many package files
means ten times as many inventory reads. No new work runs per postcode.
The trial did not include the 819-tile recovery case. That case is required
on the combined branch. Neither test establishes national throughput.

## Combined comparison on PR #71

The [Linux job](https://github.com/jamiethompson/postcod.es/actions/runs/51694899341)
and a fresh local Apple Silicon installation used `42da879`. The
[hosted Mac](https://github.com/jamiethompson/postcod.es/actions/runs/51694964904)
tested the temporary merge `6f0f3a7`. All three used Git tree
`976fe5e0eacf690aa9f0987177f0150591f5ef78`, final CPython 3.15.0,
Unicode 17.0.0, PostGIS 3.6.2 and identical application bytes in 80 files.

| Environment | PostgreSQL | GEOS | PROJ | Suite seconds | 819-tile test seconds |
| --- | --- | --- | --- | ---: | ---: |
| Hosted Ubuntu x86-64 | 18.7 | 3.15.1 | 9.9.0 | 2,217.10 | 1,382.44 |
| Hosted macOS arm64 | 18.7 | 3.15.1 | 9.9.0 | 1,416.17 | 804.76 |
| Local macOS arm64 | 18.2 | 3.14.1 | 9.7.1 | 952.99 | 586.93 |

Each ran the same 465 tests and 1,451 subtests without a skip, error or
failure. They included the exact and just-outside 150 m cases and a
restart that verified 818 saved Names tiles and recovered the last tile.
The jobs used different hardware and load. We chose routine Linux checks
to exercise a case-sensitive checkout without Homebrew. The times above
describe individual tests of the installation.

We checked each of the 56 ordered streams against its own receipt, then
compared their bytes across machines. All 4,095 rows matched, including
3,682 source-history rows across seven examples. Each example had the
same semantic, lineage and physical hashes for all 17 jobs. Only the
engine-dependent node roots differed within the release claims. Those
roots explain the different release IDs. We keep both fingerprints and
never share cached copies on the strength of a row comparison.

This evidence covers the fixture suite. Full native execution remains
disabled. [The recovery measurements](m3/authorization-profile-b6894df.md#what-a-restart-saves)
explain the remaining cost of verifying the entire input directory.
