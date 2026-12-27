# Authorization across the complete Open Names roster

## What one command can share

Consider two inputs covered by one permission. The importer has to check
both roles, releases and fields. Once it has checked them, the second worker
can use that work if the declarations are read-only and the database still
points to the exact same permission record. The clock can still run out.
A separate question is whether the same files are still in the folder.

### From the first check to the last write

1. [The executor](../../../../pipeline/src/pipeline/v4/executor.py) creates a
   fresh store for one build, intake, restart or inspection.
   [RunAuthorization](../../../../pipeline/src/pipeline/v4/authorization.py)
   copies the JSON declarations into read-only objects and arrays. It checks
   the complete lock, including each input's identity, mapping, release,
   fields and permission against both declared and live records. Ordinary
   mutable arguments to `PostgresStore.authorize` still get full validation.
2. At each authorization,
   [locked_grant_versions](../../../../pipeline/src/pipeline/v4/registry.py)
   reads and locks the current pointers and referenced records in grant ID
   order. It compares the ID, revision and digest, and uses PostgreSQL's
   table, transaction and tuple information to notice a replaced row even
   when the stored digest was left untouched. These database details have
   no place in the saved identity. A changed version requires full validation
   including the duplicated registry fields. A missing pointer fails. The
   clock is checked again, including the existing checks at writes.
3. Every operation checks installed transform bytes and the installed
   parsers for the selected products. Within a transform check, stages
   sharing code or the Unicode library share a single fresh read. Individual
   declarations have already been validated and cannot change underneath
   either worker. Each materializer and verifier finds its input and grant
   by binary search in the checked ordered lists. Resolution alone populates
   new source observations. Intake and reuse still verify source bytes.
4. [FolderChanges](../../../../pipeline/src/pipeline/v4/folder_changes.py)
   starts observing each directory before the first inventory lists it.
   Each later check verifies the starting path and its physical identity
   and looks for any pending event. Two workers share one observation.
   The first event invalidates it for both, including when a change was
   undone. One worker starts a fresh observation and performs the full
   inventory while the other waits. It checks the new observation again
   before sharing the result. Inspection still ends with a fresh listing.
   Nothing is shared with the next command.

The folder shortcut is restricted to link-free local lab trees on the
macOS data volume (kqueue) or supported Linux filesystems (inotify on ext4,
XFS, Btrfs or tmpfs). On Linux, a mount change also invalidates the observation.
Links, unsupported storage, exhausted watches, queue overflow and lost
observation all require full listings. A directory event tells us to look
again. It never proves that the contents of an individual file are correct.

### Failure paths count too

- A permission can be replaced while the locking query is waiting. Its new
  revision may have no matching record in the snapshot that began the query.
  Only if the result is short, repeat the same locking query once in a fresh
  statement snapshot. A complete changed result triggers full validation.
  Revocation and a different allowed revision retain their specific refusal
  codes. A second short result refuses with `grant_review_required`. Partial
  results never authorize work. The [concurrency test](../../../../tests/test_v4_run_authority.py)
  checks the writer is actually blocking the reader before committing.
- Missing or unreadable shared definitions stop the queue. The
  [Names test](../../../../tests/test_v4_native_names_intake.py) removes
  access to one packaged contract after setup and checks that at most one
  input per worker starts. No input is admitted. An individual damaged tile
  still allows the other 818 tiles to be saved for recovery.
- On the local Mac data volume and hosted Linux temporary memory filesystem,
  [whole-command tests](../../../../tests/test_v4_authorization_growth.py)
  require one full inventory during intake, one during reuse and two during
  inspection when observation stays quiet. A forced fallback with ten inputs requires 34, 14 and 13 full
  inventories respectively. Both paths verify the saved copies and their
  content, lineage and physical hashes.

### Why did we start listing the folder again?

The [growth test](../../../../tests/test_v4_authorization_growth.py) still
expects exactly one inventory for fresh intake on a supported, quiet volume.
If the count differs, check `clean` and `invalidation_reason` in the assertion.
The latter describes the first failed check of an active observer. An
unsupported or deliberately disabled observer can have no recorded signal.

- On Linux, `inotify` reports readiness on the directory notification
  queue. `mount_table` reports a signal on the process's mount table,
  which can change outside the input tree. Both can appear. The hexadecimal
  values describe which descriptors need attention. They cannot tell us
  whether someone created, renamed or removed a file.
- On macOS, `kqueue` gives the first directory event’s filter flags.
- A changed path, a different directory at the same path or an error
  checking the observer also ends monitoring. We keep no path or exception
  text. Reading this result never polls the operating system again.

A fresh intake has `3N + 4` live checks for N input files. In the
[first Ubuntu attempt](https://github.com/jamiethompson/postcod.es/actions/runs/52151133774/attempts/1)
with 100 inputs, 99 checks confirmed an unchanged tree. The other 205
included the first inventory. The original trigger is unknown.

[A later Ubuntu run](https://github.com/jamiethompson/postcod.es/actions/runs/52165528721)
recorded 301 clean checks and three inventories in 304 checks. Its first
signal was `mount_table=0xa`. The diagnostic cannot tell us what caused
the second refresh or the earlier 205 inventories. Two separate simulated
mount signals reproduced the three-inventory result.

The test now counts the original Linux poll results without reading twice.
Each mount-only notification at a live check (`POLLPRI` with or without
`POLLERR`) requires exactly one extra inventory. The combined directory
and mount signal counts as a single directory event. The deliberate file
mutation must produce an inotify signal on the hosted Linux runner.
Unexpected directory events, unaccounted scans, failed monitoring and
a second change during the same scan still fail the quiet-volume check.
Every live check must still have exactly one inventory or one clean result.
M mount changes during a quiet intake of N files cost (1 + M) × N member
visits. Frequent changes can still make the work quadratic.

### Recovering after a single change

[The worker tests](../../../../tests/test_v4_folder_refresh.py) pause the
first worker during the new listing. The other worker must wait. An error
closes every acquired handle before the waiting worker proceeds. No worker
can reuse the old listing, a partial listing or an unverified one.

Every refresh checks the root again and registers each directory before
listing it. If another event arrives during the scan, a registration fails
partway through, or a file link breaks coverage, we discard the observation
and check the whole roster once without monitoring. That check includes
folders already passed. There is no retry loop. When no observation is
available, each worker independently checks every member at every checkpoint.
A failed first registration needs just the initial unmonitored walk.

**Whole command on macOS.** Create and remove a temporary file in the
fixture input folder before call N to `unchanged` during single-worker
intake with one permission. Count real file visits during intake. The
comparison starts at `4d938bd`. No raw supplier data is involved.

| Files | Rows per added file | Live checks | Inventories before → after | Visits before → after |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 1 | 34 | 25 → 2 | 250 → 20 |
| 100 | 1 | 304 | 205 → 2 | 20,500 → 200 |
| 100 | 10 | 304 | 205 → 2 | 20,500 → 200 |

Two-worker reuse took one inventory and inspection took two. For each
case, intake identities, content, source history and physical hashes
matched through both operations. The growth test holds rows per added
file at one for the transient event. Quiet runs still require just one
initial inventory. A refresh adds a single check of the new observation
after the walk. It does not skip any live grant or clock check.

**Nested folders on macOS.** These separate probes use N invented tiles
plus one shared header across G equally populated groups. List once,
recheck `3N + 4` times with a transient change in the last group before
recheck N, then leave an extra file there for one more check. The counts
include that final refusal. All cases failed with `unexpected_part` and
stopped the run as required. Each full inventory covers G + 3 folders.

| Tiles / groups | Directory listings before → after | Member checks before → after | Watch registrations before → after |
| --- | ---: | ---: | ---: |
| 10 / 1 | 108 → 12 | 298 → 34 | 4 → 12 |
| 10 / 10 | 351 → 39 | 298 → 34 | 13 → 39 |
| 100 / 1 | 828 → 12 | 20,908 → 304 | 4 → 12 |
| 100 / 100 | 21,321 → 309 | 20,908 → 304 | 103 → 309 |
| 819 / 3 | 9,870 → 18 | 1,348,901 → 2,461 | 6 → 18 |

A stable tail needed no further walks before the deliberate extra file.
The earlier observer closes before registering a replacement, so only one
set of registrations is live. These are filesystem operation counts.
The probe omits database, grant and parser work. Frequent changes or an
unsupported volume can still force a full walk per check. Measure those
cases on the intended volume before accepting a national build.

### Count all the work

The [growth regression](../../../../tests/test_v4_authorization_growth.py)
counts calls from entry to return, including creating and verifying the
declarations. We used an Apple Silicon lab, CPython 3.15 and PostgreSQL 18.
The first two columns compare 10 and 100 invented inputs. Each command
started over, including reuse and inspection.

| Operation | Previous policy evaluations per input | Current per input | Live grant checks at 10 / 100 files | Full listings at 10 / 100 files |
| --- | ---: | ---: | ---: | ---: |
| First intake | 68 / 608 | 2 / 2 | 34 / 304 | 1 / 1 |
| Verified reuse | 28 / 208 | 2 / 2 | 14 / 104 | 1 / 1 |
| Inspection | 26 / 206 | 2 / 2 | 13 / 103 | 2 / 2 |

The [recovery test](../../../../tests/test_v4_native_names_intake.py) has
819 Names files, seven other inputs and a shared header. We counted
`check_roster`, `validate_input` and `policy._evaluate` during each of the
first two `run_lock` calls, with the installed CLI variable unset so the
two workers were also counted. Request generation and the later deliberate
refusals are outside the measured calls.
[The baseline](https://github.com/jamiethompson/postcod.es/issues/49#issuecomment-8122590155)
is `856bd08`.

| Phase | Full listings before → after | Input validations | Policy evaluations | Evaluations per input | Live grant checks |
| --- | ---: | ---: | ---: | ---: | ---: |
| First attempt | 2,481 → 1 | 2,049,306 → 826 | 4,098,612 → 1,652 | 4,962 → 2 | 2,481 |
| Restart | 832 → 1 | 687,232 → 826 | 1,374,464 → 1,652 | 1,664 → 2 | 832 |

Both commands enrolled four directories and loaded full current grant records
once each. Together they checked for folder events 3,311 times. One worker
reached the deliberate last-file failure. Two workers verified the 818 saved
Names copies, restored one and retained 820 records with one exclusion.
The intake implementation is part of the transform fingerprint. Resolve
a fresh executable lock after updating it. Do not carry an earlier run ID
or cache entry across different executable identities.

### What can still grow

The read-only copy costs memory proportional to the input declarations.
The initial listing keeps paths and file identities, plus one watch per
directory. No source rows are buffered for these checks. With stable local
folders and a fixed grant count, ten times the inputs needs ten times the
input validations and policy evaluations. The work to find all individual
inputs grows as the file count times its logarithm.

The fallback still visits every file on each authorization. Ten times the
files and ten times the checks can therefore still mean a hundred times
the visits. Likewise, each live check must lock all referenced grants.
Ten times as many independent grants and checks can require a hundred
times as many grant rows. The small fixture shares one grant. Full current
record validation at startup also depends on the size of the registry.

[Live authority tests](../../../../tests/test_v4_run_authority.py),
[folder tests](../../../../tests/test_v4_folder_changes.py) and
[write deadlines](../../../../tests/test_v4_permission_stop.py) exercise
these boundaries. The national data and full native execution guards stay
in place. [Issue #49](https://github.com/jamiethompson/postcod.es/issues/49)
remains open.

## When several permissions apply

When every grant must be in force, the latest start is the first possible
instant. The earliest expiry or review is the first excluded instant.
[GrantWindow](../../../../pipeline/src/pipeline/v4/policy.py) computes those
two UTC timestamps from the validated read-only declarations in one
invocation. Construction takes two passes over the grants and parses each
present deadline once. The window uses two dates and a reference to the
existing grants. It copies no source rows.

Every check still reads the clock. While the reading is within the interval,
checking the dates takes two comparisons. Outside it we walk the original
grants at that same instant to identify the first refusal in declaration
order. This also covers the clock going backwards. Changing the database
grant still forces full validation. The window has no authority over the
database or the files.

### Measuring independent permissions

Using the [growth fixture](../../../../tests/test_v4_authorization_growth.py),
we varied the permissions and kept one row per added file for the
[paired trials](https://github.com/jamiethompson/postcod.es/issues/49#issuecomment-8123516102).
The baseline is `b30ac4d`. These counts include setup. Individual date checks
count calls to `_check_grant_time`, including two per input during policy
evaluation. The extra interval check column counts calls to `GrantWindow.check`.
Clock reads and the number of current version rows returned by PostgreSQL
were identical on both revisions.

| Fresh files | Grants | Largest group | Individual date checks before → after | Interval checks | Clock reads | Version rows |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 1 | 10 | 120 → 20 | 100 | 120 | 34 |
| 10 | 10 | 1 | 1,020 → 20 | 100 | 120 | 340 |
| 100 | 1 | 100 | 1,110 → 200 | 910 | 1,110 | 304 |
| 100 | 10 | 10 | 9,300 → 200 | 910 | 1,110 | 3,040 |
| 100 | 10 | 91 | 9,300 → 200 | 910 | 1,110 | 3,040 |
| 100 | 100 | 1 | 91,200 → 200 | 910 | 1,110 | 30,400 |

At 100 files with 100 grants, two-worker reuse went from 31,200 individual
checks to 200 plus 310 interval checks. Inspection went from 20,800 to 200
plus 206. All six cases matched their original input IDs and job content,
lineage and physical hashes. Each trial reused the original admitted copies.
The regression covers both shared and separate grants at both file counts.
[Boundary tests](../../../../tests/test_v4_grant_window.py) include fractional
seconds, open-ended grants and several deadlines reached together. In the
three-grant example one permission limits the interval. It starts at
midnight and requires review or expires at noon. Each position in the
ordered list takes a turn imposing those limits. Omitting an endpoint or
relying on just one permission can wrongly allow work.

The 819-tile failure and recovery still took 9,091 and 4,146 clock readings.
All 826 input identities and all 827 sets of content, lineage and physical
hashes matched. The policy implementation is fingerprinted, so the policy
node key changed. The 826 intake keys and aggregate Names receipt matched.
Resolve a new execution lock after this change.

With ten times the files and independent grants, the registry still returns
roughly a hundred times the rows. The query locks every live permission and
its record at every authorization. Reducing that work needs a separate proof
that revocation and replacement cannot go unnoticed, including during reuse.
Candidate creation also retains one complete date check after hashing coverage.

## Earlier measurements within one permission check


[Issue #49](https://github.com/jamiethompson/postcod.es/issues/49) records a measured
problem with the complete invented 819-tile Names fixture: one current-grant
authorization took 2.870 seconds across 826 total input members. Profiling found
2,480 repeated grant-structure validations and 826 canonical hashes of the same
large grant inside one semantic-lock calculation.

The correction groups input permission evaluations by grant for each call.
Declaration structure is validated once per group; every input still receives
its own role, release, field, territory, purpose and operation-clock checks.
Semantic-lock construction calculates each grant digest once in that operation.
Nothing is retained between calls. Every executor authorization, current-pointer
lock, current registry read, full source-roster check and source-byte verification
remains in place.

The follow-up profile identified canonical text validation as the largest
remaining cost. ASCII text is already NFC and contains no surrogates, so its
existing canonical result can return immediately after the Unicode-runtime
check. Non-ASCII text follows the same normalization and surrogate rejection
path as before; the encoding contract and golden results do not change.

On the same local CPython 3.15 / PostgreSQL 18 fixture helper, the first grouping
change reduced authorization to 0.532 seconds. With the ASCII fast path, three
subsequent measurements were **0.3064, 0.3063 and 0.3091 seconds**; resolution
took 0.603 seconds (baseline 2.164). These are local single-authorization timings,
not full intake or national benchmarks. Full 819-node cold/reuse/recovery and
installed acceptance remain separate gates.

Tests cover a denied final member's role/release/field, review expiry between
members in one call, revocation and malformed declarations between calls,
semantic-lock equality with the repeated-digest reference, ASCII control
escaping, Unicode normalization and surrogate refusal. Existing rights,
canonical, roster and intake tests remain applicable. Runtime code fingerprints
change, requiring newly resolved locks; encoding and semantic rules do not.

## What repeats on hits and misses

At `86f1299`, one probe takes one shared admission lock, checks the exact
stored copy and uses its identifier when reporting damage. A two-session
test demonstrates that a second writer must wait during verification. After
rollback the replacement succeeds and the incident still names the original
copy. The verifier also checks the grant at the operation clock, the roster
on disk, applicable source bytes, receipts and locked parent copies.

To reproduce the historical counts, use the checkout at `86f1299`. The
current [recorded reuse path](../m2/execution.md#recording-reuse-while-permission-is-still-current)
also writes run history on a hit.

To isolate file count, extend the invented request in `tests/v4_policy_fixture.py`
with distinct one-record LIDS 10 members under the same grant. Resolve each
request, register it in the owned test database, and call `store.cached` on the
policy node once per input before admission. Admit that node and repeat the
probes. The policy node isolates a single admission from recursive dependencies.
Every hit matched the admitted copy ID and all three receipt hashes.

| Files | Probes per case | Roster passes per case | Input validations per case | Live and locked input evaluations together per case | Admission locks per case | Ordinary cursor execute calls, miss / hit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 10 | 10 | 100 | 200 | 10 | 110 / 230 |
| 100 | 100 | 100 | 10,000 | 20,000 | 100 | 1,100 / 2,300 |

The counters wrapped `check_roster`, `validate_input`, `policy._evaluate`,
`authorize` and the psycopg cursor methods. Each hit also opened one server
cursor and one COPY. These counts describe calls, not packets. At 1,000 files
a separate single probe made 1,000 validations and 2,000 input evaluations
on either path. A miss used 11 ordinary cursor calls and a hit used 23.

| Roles in the grant | Role lookups per permission pass | Membership sets per pass | Rights entries across the plan | Full grant digests for planning | Grant bytes hashed for those entries | Separate policy closure bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 100 | 1 | 601 | 1 | 2,620 | 2,935 |
| 1,000 | 1,000 | 1 | 6,001 | 1 | 19,720 | 20,035 |

The canonical sizes depend on the role names. This measurement appends
`lids_10.probeN` roles starting at the original input count. One miss also
hashed the grant twice during authorization, for 5,240 and 39,440 bytes.
A verified policy hit additionally checked its stored grant digest, taking
those totals to 7,860 and 59,160 bytes. The planner hashes each complete
grant once for all rights slices. It separately hashes the policy closure.
The role comparison test in `tests/test_v4_policy_planning.py` recorded
100 and 1,000 equality checks after grant validation. The earlier ordered
list took 5,050 and 500,500 positions by calculation.

**File-count scaling remains open.** Each probe still validates the entire
retained definition, compares the authoritative grant and walks the input
directory. A change to another member or to the active grant must still be
visible at the required boundary. A future change needs to separate validation
of immutable definitions from these live checks and demonstrate the same
refusals. Simply remembering the previous permission result would be unsafe.

## What repeats inside one Names check

The packaged tile list tells the reader which filenames belong to this
release. The physical roster is what is actually in the input folder.
They serve different purposes. The reader keeps the ordered list and indexes
the same names in a set for individual lookups. The validator calculates
the expected reader description once per call, including the hashes of the
two Python modules and two packaged contracts. Each tile must still match
that description with its own valid header digest. The complete roster must
then agree on one shared header. Even alternating digests cannot trigger a
fresh read of the contracts per tile.

The following counts compare `f862389` with the focused correction. Use
`NativeNamesIntakeTests` in `tests/test_v4_native_names_intake.py` to resolve
the invented request and register the grant in a disposable PostgreSQL lab.
Wrap `Path.read_bytes`, `native_names_parser_descriptor`, `validate_input`,
`policy._evaluate` and `check_roster` during two consecutive calls to
`store.authorize`. Both calls gave the following counts **per call**.

| Work for 819 Names tiles among 826 inputs | Before | After |
| --- | ---: | ---: |
| Expected Names descriptor builds | 819 | 1 |
| Bytes read from the packaged tile list | 12,746,916 | 15,564 |
| Local-type contract reads | 819 | 1 |
| Native Names reader module reads | 819 | 1 |
| Identity module reads including 10 other uses | 829 | 11 |
| Checks of individual input declarations | 826 | 826 |
| Input permission evaluations across declared and current grants | 1,652 | 1,652 |
| Physical directory walks | 1 | 1 |

Three additional calls without counters took 0.322, 0.325 and 0.320 seconds
before the change and 0.234, 0.230 and 0.236 seconds afterwards. These local
times include other machine activity. They are diagnostic samples only.
The tests also use incomplete lists of 10 and 100 tiles. Both still fail,
after one read of each packaged contract. A changed packaged resource on
the next authorization, an extra file and a changed final declaration with
its own recomputed digest all fail.

The adapter source changed, so an old parser fingerprint will fail and the
request must be resolved against the reviewed reader. To isolate the change
in validation, load the previous manifest implementation against the **same**
current reader files. The canonical resolved locks and all 835 planned nodes
matched. The previous and current readers produced identical records at all
821 logical positions, including one sanitized exclusion. Ordered output,
permission rules and the original files are unchanged.

Ten times as many tiles means ten times as many membership checks and
descriptor comparisons. The set holds one entry per packaged name and the
validator keeps one expected description. No national data rows enter either.
Every new probe still checks the complete definition and directory. Ten times
as many probes over ten times as many files still entails a hundred times
as many file visits. Full native execution remains gated.

## Checking the input folder

[`check_roster`](../../../../pipeline/src/pipeline/v4/manifest.py) compares the
declared files with what the worker can see on disk. It resolves the data
root once at the start of each walk. Each file still needs its own strict
path resolution. The worker checks that the file stays inside the data root
and uses one filesystem metadata result to check both the file type and the
device and inode. Those two numbers identify a file even when it has two
names. The shared header is checked once as a physical file.

The previous recursive glob could silently pass over an unreadable directory.
An invented extra file hidden there let a request pass the folder check.
The walker now reports a listing error and refuses to accept an incomplete
inventory. It also rejects nonregular entries such as named pipes without
opening them. A directory link encountered during traversal still fails.
The [regression tests](../../../../tests/test_v4_roster_paths.py) exercise
these cases, including the redacted CLI error and a repeated walk after
removing the header. Folder and file names are sorted within each directory
to give a stable first error for a fixed set of faults.

On Linux, the monitor can take the last two file descriptors for the
mount table and inotify. If a directory listing then reports `EMFILE`
while the observer is active, close it and start the entire walk once
more without monitoring. Discard both sets of paths and physical identities
from the first attempt. Resolve the starting folder again and check that
it is an existing directory inside the original data root before either
walk. An outside directory fails even if every member links back inside.
Compare only the complete second inventory with the original declaration. Permission errors, an unmonitored failure or
another interrupted listing still stop the check.

The [folder tests](../../../../tests/test_v4_folder_changes.py) interrupt
a listing with 10 and 100 tiles plus a shared header. Both sizes require
one partial walk and one fresh walk. An extra file on the second walk still
fails. Separate Linux processes exercise one, two and three free descriptors
on tmpfs. Only the third case retains monitoring. On the Mac the nested
folder requires a fourth descriptor because the observer holds a queue
and an open handle for each of the two directories. Both platforms test
the exact walk count and verify that the observer releases its handles.
The retry adds at most one walk to the first check, with memory proportional
to the file count.
Subsequent checks must list everything again. Ten times as many files and
ten times as many checks can still mean 100 times the work. Measure this
on the actual working volume inside a future build job before relying on
monitoring at national scale.

The CLI requires a real data root. Within it, the declared input folder can
be a link to another folder under that root. For example, if `data/inputs`
points to `data/store`, the roster check walks all of `data/store` under
the declared name. An extra file there still fails. A target outside
`data` fails even if the contents match. A directory link found *below*
the starting folder is refused, since skipping it could hide files and
following it could visit the same files twice. Individual source readers
can impose stricter rules.

### Comparison with `baf093c`

We used the [invented native Names request](../../../../tests/test_v4_native_names_intake.py)
on Apple Silicon with CPython 3.15.0. For the smaller filesystem check we
retained 100 tiles on disk and in the declarations. Both cases included
seven other inputs and the shared header. Only the full roster is eligible
for native Names intake. We counted path resolutions separately from the
timed trials, then ran two warm-up pairs and ten pairs alternating which
implementation went first.

| Files | Root resolutions before → after | Strict member resolutions | Median walk before → after |
| ---: | ---: | ---: | ---: |
| 108 | 109 → 1 | 108 → 108 | 6.65 → 4.51 ms |
| 827 | 828 → 1 | 827 → 827 | 49.53 → 33.48 ms |

Both implementations gave the same refusals for a missing member, an extra
file, a hard link, a link escaping the root, a directory in place of a file
and a declaration outside the namespace. The calculation of input identities,
hashes, grants, street choices and source history is unchanged. These times
cover one warm filesystem walk. They exclude file hashing and database work.

### Why the walk still repeated at that checkpoint

The grant lock protects a database record. It cannot stop a file appearing
between two checks on the same connection. A previous successful listing or a
top-level directory timestamp cannot establish that a nested folder still has
the expected files. At that checkpoint no listing survived between checks. The [current command](#what-one-command-can-share) can observe an unchanged local tree.

Each walk keeps path and file identity sets proportional to file count and
sorts the names in each directory. It does no work per data row. Ten times
as many files still means ten times as many member checks per walk. If it
also means ten times as many independent checks, total member visits grow a
hundredfold. Before reducing the number of walks, we need to demonstrate
how each worker would detect a changed folder at every required check.
[Issue #49](https://github.com/jamiethompson/postcod.es/issues/49) stays open.
