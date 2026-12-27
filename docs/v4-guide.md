# Understanding V4

This guide explains what postcod.es builds, how it reaches an answer, and how to
read the results. It assumes you are comfortable with code and databases, but
does not assume specialist knowledge of address datasets or data pipelines.

I’m Alex, the lead developer. I maintain this explanation alongside the code.
The [developer map](agent/codebase-map.md#v4) shows where to find a rule, how
it affects an answer and which test to run before changing it.

## What we are building

V4 turns several address and mapping datasets into a reproducible set of postcode
lookup tables. For a postcode, we want to establish its directory status and,
where the evidence supports it, offer relevant street names. We also retain the
evidence needed to explain each street decision.

This repository builds the data. It does not add an HTTP API server. Another
application could eventually use the generated lookup tables.

The whole project is preproduction. V3 has never served production users. We keep
a pinned V3 checkout and its recorded results for comparison; we do not need to
maintain a live V3 service while developing V4.

## Where we are today

We use **native** to mean the supplier's original file format. A **fixture** is a
small, deliberately constructed test dataset with a known expected result. A
**snapshot** is a particular release of a dataset; its publication date may
differ from the dates of the information it contains.

The current delivery boundary is as follows.

- The complete PostgreSQL build works on small, invented test datasets. These
  fixtures exercise matching, ranking, evidence tracking and recovery.
- Readers for the supported native supplier formats are implemented. Native
  LIDS and ONS intake is merged. Names and spatial intake are under review
  in [#51](https://github.com/jamiethompson/postcod.es/pull/51) and
  [#52](https://github.com/jamiethompson/postcod.es/pull/52).
- Connecting admitted native records to matching is still in progress under
  [#50](https://github.com/jamiethompson/postcod.es/issues/50), starting with
  [#53](https://github.com/jamiethompson/postcod.es/pull/53). We have tested
  language selection through lookup in [#60](https://github.com/jamiethompson/postcod.es/pull/60).
  We still need to establish when the property and street links were valid.
- Complete native builds remain blocked in the executable path. There is no
  accepted national V4 dataset or published V4 release yet.

Passing a small fixture proves a particular behavior. It does not establish
national coverage, national performance or permission to use a supplier's data.
The [M3 delivery issue](https://github.com/jamiethompson/postcod.es/issues/19)
holds the current implementation status and review evidence.

### Can I develop on a Mac and test on Linux?

Yes, for the examples we have tested. You can develop on an Apple
Silicon Mac. Routine GitHub checks run on Ubuntu so a mistake such as
using the wrong capital letter in a filename is easier to catch. We keep
a Mac job for changes that might behave differently on the two systems.

| Tested on | What we checked |
| --- | --- |
| Ubuntu 24.04, x86-64 | A fresh installation on a case-sensitive disk without Homebrew |
| Apple Silicon, macOS | Both a local installation and a fresh GitHub runner |

The [same 465 tests](spec/pipeline_v4/linux-install-proof.md#combined-comparison-on-pr-71)
passed on all three installations. They include restarting after the last
of 819 files failed. We still need separate evidence for a national build.

Two machines can give the same answer for the same reasons even if they
use different database builds. We keep each machine’s build record, then
compare the actual streets in order, their shares, why each answer was
offered or withheld, and every link back to the source.
We also check that both machines produced all 56 expected files from seven
examples. If they both missed the same example, comparing only the files
that happened to exist would miss the problem.

## Follow one postcode through the build

```mermaid
flowchart TD
    A[Original supplier files] --> B[Check permission, format and completeness]
    B --> C[Import records with their source references]
    C --> D[Connect postcode, property and street facts]
    D --> E[Decide which evidence can count]
    E --> F[Rank street choices and build lookup tables]
    F --> G[Verify the candidate before any later publication]
```

The files play different roles. No single source supplies every answer.

| Source or identifier | What it contributes |
| --- | --- |
| ONS Postcode Directory, or ONSPD | Postcode membership, introduction/termination months, territory and available coordinates. |
| National Statistics UPRN Lookup, or NSUL | Assignments from a property's UPRN to a postcode. Some properties have no supplied postcode. |
| UPRN (Unique Property Reference Number) | An identifier for a property. It is not a street or postcode identifier. |
| Open USRN (Unique Street Reference Number) | Street identifiers and associated street information. A USRN does not itself supply the display name we need. |
| Linked Identifiers, or LIDS | Role 11 connects properties to streets; role 10 connects whole-road identifiers to streets. The direction and role of each link matter. |
| Open Names | Names and source-backed alternatives for features such as whole roads, road sections and full postcodes. A road can carry a postcode district such as `LN1`; that field does not identify the streets serving a full postcode such as `LN1 1AA`. |
| Open Roads | Road segments and their geometry. A segment identifier is not a whole-road identifier, USRN or postcode assignment. |

For an invented example, suppose a property belongs to postcode `AA1 1AA`.
NSUL supplies the property-to-postcode assignment. A LIDS 11 record connects that
property to a USRN. A LIDS 10 record and Open Names feature supply a name for the
street. The directory supplies the postcode's relevant lifetime and status.

That chain is a candidate explanation, not an automatic vote. We still need to
check dates, conflicting links, name suitability and permission. When the chain
is eligible, the property contributes one vote to the street. Repeating the same
relationship in several source records does not create extra properties or votes.

In code, `postcode_norm` is the compact lookup key (`AA11AA`), while `postcode`
is the display form (`AA1 1AA`). Keeping those names distinct avoids accidental
comparisons between different representations of the same postcode.

## What the numbers mean

Consider ten distinct properties assigned to a postcode. Eight have eligible
links to Example Road; two have unresolved street links.

| Measure | Value | Meaning |
| --- | --- | --- |
| `property_total` | 10 | All known properties assigned to this postcode in the selected snapshot. |
| `property_count` for Example Road | 8 | Properties whose evidence can support this street. |
| `named_property_total` | 8 | Properties supporting the displayed street choices altogether. |
| `unresolved_property_total` | 2 | Known properties that cannot contribute eligible named support. |
| `support_share` for Example Road | 1.0000 | Example Road has all the support among the displayed choices: 8 out of 8. |

That share does **not** mean a 100% probability that Example Road is correct, or
that all ten properties have been resolved. The denominator for share is the
displayed support. The separate property counts expose the missing two links.

If a property has two competing current street identifiers, we retain the
property in the postcode total and withhold its named vote. Otherwise uncertainty
would disappear from the denominator and make the answer look more complete
than it is. An unassigned property with no postcode creates no invented postcode
total at all.

The exact count, conflict and ranking rules are in the
[matching contract](spec/pipeline_v4/contracts/matching-v1.md).

### What happens when three streets tie?

Suppose High Street, Market Road and Park Lane have one property each. We show
four decimal places, so three equal shares of `0.3333` leave `0.0001` to assign.
The first street in the agreed tie order gets that last unit. The shares then
add up to exactly `1.0000`.

Suppose the supplier also calls High Street **Stryd Fawr**. Sorting by the
displayed words would move it from first to last when someone switches to Welsh.
That could move the extra fraction to Market Road. The version under review
uses the same sorting key for both labels. It compares the two standardized
names and uses the one that comes first in byte order, here HIGH STREET.
That key stays put when the reader switches languages.

In the [three-street test](https://github.com/jamiethompson/postcod.es/pull/60),
Stryd Fawr keeps first place and its `0.3334` share. Market Road and Park Lane
each keep `0.3333`. A second record saying only Stryd Fawr adds evidence for
the same street. It cannot give one property a second vote. If the supplier
also gives a different, unrelated name, we withhold the disputed vote.

### What if two records disagree about the Welsh name?

Imagine two road records linked to the same street identifier (USRN).

| Road record | English | Welsh |
| --- | --- | --- |
| A | High Street | Stryd Fawr |
| B | High Street | Stryd Newydd |

Reading just the English column hides a disagreement. We compare the pairs
before choosing what to display. In this example the property still counts
towards the postcode total, but it casts no street vote. We keep both records
so someone investigating the result can see why.

Now suppose we have only road A and a second observation of that same road
saying “High Street” with “A123” in the other name field. A123 is a route
number. It supplies no competing street name. A Welsh reader still sees
**Stryd Fawr**, and both observations support the same vote.

What if road B simply leaves the Welsh name blank? Road A still supplies
**Stryd Fawr**. We use that spelling when Welsh comes first in the build
settings. We keep B’s English record as evidence and leave its Welsh field
blank. Missing information and contradictory information lead to different
decisions.

### What if the records belong to different streets?

Give A and B different street identifiers and one property each. Each street
now has a consistent name of its own. They keep **one vote each**. English
readers can see High Street twice with different identifiers. Welsh readers
see Stryd Fawr and Stryd Newydd. A third street called only High Street
cannot tell us which of those pairs it belongs to, so it stays separate.

Now take B out of the example. Another property’s street record says only
Stryd Fawr, with no language recorded. There is just one pair at the postcode
that includes Stryd Fawr. We can count both properties together under that
pair. We retain both street identifiers in the evidence, leave the public
identifier empty and flag the ambiguity. The original missing language
stays unknown. [See the Welsh and Gaelic tests](../tests/test_v4_native_names_voting.py).

### Why did these two properties lose their votes?

Suppose the first property has no street link. The second has a link, but
the only name on it is the route number A390. The postcode has two properties,
zero votes and two unresolved properties. Its summary gives both reasons.
Look at the second property and you should see only the unsuitable name.
Telling someone to look for a missing link there would send them looking
for a link we already have.

## Why a plausible street name may still be withheld

A link can be well-formed and still be unsuitable evidence. A road number such
as `A123`, an unnamed segment, or a nearby line on a map does not establish a
property's postal street. Two credible, incompatible names may require a choice
instead of an automatic selection.

Dates matter too. A postcode can be terminated and later allocated again.
Evidence from the older allocation must not silently become evidence for the
new one. A file published in September may contain address data from June; its
publication date does not make every relationship current in September.

We distinguish evidence that is demonstrably outside the relevant lifetime from
evidence whose timing is unknown. The first is stale; the second is unresolved.
Neither gets a confident vote. Different datasets do not need identical release
dates, but we need enough evidence to align their facts safely. This native-data
alignment is part of the work still underway.

An empty street list therefore does not prove that no street exists. It may mean
we lack eligible evidence or do not support that territory's street data. The
initial Great Britain path refuses BT lookups before checking membership.
Crown Dependency directory status and street coverage are separate capabilities.
The [territory rules](spec/pipeline_v4/contracts/territories-v1.md) explain those
boundaries. Automatic prefill remains disabled.

### What does a nearby road tell us?

For eligible Great Britain postcodes with no named property votes, the fixture
build checks road segments within 150 metres of the postcode point. It measures
the shortest straight line to the road. A bypass 20 metres away can be closer
than the residential street 80 metres away that actually serves the properties.
We keep these distances for private checks. They cannot add a street to the
public answer.

Imagine drawing a square extending 150 metres in each direction from the
postcode point. A spatial index helps us find roads whose outlines might
touch that square. We then measure the actual distance. A road that
starts 120 metres east and 120 metres north and continues east is inside
the square at its start, but its nearest point is about 170 metres away.
It fails the distance test.

With 200 points and 1,000 roads spread out, the index gave us 184 pairs
to check closely instead of 200,000. When we put the same number into
five clusters, 31,200 pairs were genuinely close. We have to keep them
all for review. [Compare both layouts](spec/pipeline_v4/m3/spatial-search.md).

We decide which roads are in range before rounding the distance for
display. In the [boundary test](../tests/test_v4_m2_transforms.py), one
road is exactly 150 metres away. A second is just 0.4 millimetres farther
away. Both display as 150.000 metres. Only the first passes the distance
check, and neither earns a vote.

### What if a street does not apply?

Imagine a postcode that covers a place with no named street. If we have
verified that fact for the whole postcode, we should ask for manual entry
even if two names turn up in the property data. The build keeps the evidence
for review and offers neither name. A postcode that has no geographical
location also skips the nearby-road check.

Finding no names in a file proves neither of those things. It can simply
mean that our information is incomplete. The [postal exceptions table](spec/pipeline_v4/contracts/special-cases-v1.json)
has no approved postal classifications. These examples use invented records.

## How we explain and reproduce an answer

**Provenance** means the record of where a fact came from and how it was used.
For a displayed street, we retain links back through the matching decisions to
the contributing source members and records. Equal row numbers in two files
remain different source records. Duplicate facts may collapse to one output,
while both original records remain traceable.

**Determinism** means that the same declared inputs, rules and relevant runtime
produce the same result. Ties have explicit ordering rules. Running with two
workers instead of one should change how long the job takes, not its answer.
Reordering the original source records can leave the answer unchanged while
changing the evidence's record locations; those are different things to compare.

A **lock** records the exact build inputs and rules. A **digest** is a fingerprint
used to detect changes in bytes or structured results. Matching a file's digest
shows that we have the expected bytes; it does not prove that those bytes contain
true facts, complete coverage or usable rights.

The build records output **receipts** describing what completed and which inputs
and results it belongs to. We separately check the answer, its supporting
evidence, and the stored output. That lets us distinguish a changed decision from
a missing or damaged stored copy.

A genuine source record can still point to the wrong kind of identifier.
For example, a matching result might say it influenced postcode `!`. We
reject that result before saving it for reuse. Waiting until the final
lookup would let a later run pick up the same broken result.

## What happens when a run fails

If one file is damaged, its partial import is discarded. Other independent
files can still finish. But every worker needs the same agreed list of files.
If a check of the whole folder finds an extra or missing file, the scheduler
stops handing out work. It also stops if a subfolder cannot be read.

For example, imagine the importer finds every file on the list, plus a
folder it cannot open. That folder could contain an extra copy of a file.
The importer has to be able to check. Restore access and make sure the
contents match the original list before trying again.

The scheduler also stops when permission is withdrawn or an installed file
needed to read the data goes missing. The one or two jobs already in progress
must still pass their final checks before saving anything.

Imagine we are checking a saved directory of postcodes. While we check one
of its source files, we discover that the installed list of expected tiles
has disappeared. We stop and report the missing resource. We can still use
the saved directory after restoring the installation and checking it again.
If a table belonging to the saved directory itself is missing, we set that
copy aside and record the damage. Only the second case needs a rebuild.

On a later attempt we check permission again and verify each completed file.
The database holds the permission record steady until it has saved which
copy this run used. Time can still run out. If the permission expires or
comes up for review during that step, the database undoes that entry.
Earlier entries stay in the history. A later run has to check them again.

If several things went wrong, the error you see is the first one in the
build plan. Fixing it may reveal another problem.

### What is a tile?

Imagine laying a square grid over Great Britain. In the
[OS Open Names CSV download](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-getting-started-guide/obtaining-os-open-names-data),
a **tile** is one 20 km by 20 km square. Ordnance Survey supplies 819 CSV
files, one for each square in the download. The filename is a grid reference,
such as `HP40.csv`. Inside are rows for individual features such as streets,
places and postcodes. A city tile can have many more rows than a rural tile
of exactly the same size.

Our recovery test uses all 819 filenames with a few invented records in each.
We deliberately change the final file during import. The first 818 completed
files remain available. The failing import rolls back, and a resumed run
checks the earlier work before completing the restored file.

### What if a stored copy changes?

The system checks the exact stored copy it intends to reuse. If another
worker wants to replace that copy, it must wait until verification finishes.
If the check fails, the incident identifies the copy that failed, even if a
replacement arrives immediately afterwards.

When you inspect an earlier build, several streets may depend on one stored
table. We check that table once while the database keeps it locked. If you
rebuilt the input later, two copies can exist. Inspecting the old answer
still requires the exact copy it used. A healthy replacement cannot hide
damage to the original. Each inspection starts again with current permission
and checks the deadline before returning anything.

Reuse also checks current permission. A result does not remain usable merely
because a previous run was allowed to produce it. Damaged stored output causes
an integrity failure; explicit recovery must reproduce the expected answer and
evidence before a replacement is accepted. See the
[execution and recovery contract](spec/pipeline_v4/m2/execution.md) for the
commands and exact checks.

### What if permission expires while we work?

Imagine a review is due at noon. We start checking a result at 11:59 and
finish at 12:01. Nobody edited the permission record, but the deadline passed.
We check the clock again as we record the result. If the deadline has passed,
the database undoes that write. The previous result stays on file and still
needs current permission before anyone can reuse it. Checking the time again
doesn’t require another walk through the folder.

Now imagine a second permission starts at 10:00. We can use both from
10:00 until just before noon. The importer works out that overlap once
for the command, then checks the current time against it at every write.
At noon it goes back to the individual permissions to explain which one
stopped the work. It still asks the database whether anyone changed or
withdrew a permission. That last step gets more expensive as the number
of separate permissions grows.

### Can an answer accidentally support itself?

Suppose we suggest West Parade because a property belongs to that street.
If the only reason we think it belongs there is our own suggestion, we have
a circular explanation. A build with a circle anywhere in the evidence fails,
even if the other streets have sound explanations.

We start with the original records. Each later conclusion keeps a count of
the links it is still waiting for. When we verify a conclusion, we follow
its links to the conclusions that depend on it and reduce their counts.
Anything that reaches zero is ready. If work stops with outstanding links,
there is a circle somewhere in that group.

Keeping an index of those links lets the database go straight to the affected
records. We pay for that index in temporary space. The
[worked examples](spec/pipeline_v4/m3/lineage-checks.md) show how the cost
changes with a long chain and with one record used in many places.

### What if the sources have different permissions?

Suppose one record draws on two files covered by permission A and a third
file covered by permission B. Its evidence must list A and B once each.
Listing A alone leaves a gap. Adding permission C would also be wrong.
Even a list of the right length can be wrong if it contains A and C.

The database groups the permissions by record and compares both lists.
It used to reread a large table of expected lists for each record. The
[worked comparison](spec/pipeline_v4/m3/lineage-checks.md#checking-the-exact-permissions)
shows how that cost grew even with just three steps between source and answer.
We still check separately whether the permissions are current.

## Why a small build can hide a big problem

The 819-tile example tests recovery across many files. A file containing
millions of records tests something else. Even a tenth of a millisecond of
extra work per record adds about 72 minutes across 43 million records.
That is the size of a reported historical import, not a measured V4 runtime.

File count used to make each individual import more expensive. With 10
input files, starting from scratch took 68 permission evaluations per file.
With 100 files it took 608 per file. The importer kept checking the whole
list before it worked on each file.

### What can we check just once?

Suppose the same permission covers all 819 tiles. We check every tile
against the permission declared in the request and against the current
database record. We keep a read-only copy of the checked instructions for
this command. That brings the cost down to **two evaluations per file**
at both sizes. A restart starts those checks again.

Permission can still change. Before reusing or writing work we ask the
database which revision applies, hold it steady and check the clock.
If the revision or its underlying record has changed, we read the full
details again. A revoked or expired permission stops the work.

The folder can change too. We list it in full at the start. On supported
local disks, the operating system tells us when someone adds, moves or
removes a file. We start listening in each folder before listing its
contents. If anything changes, or we cannot reliably listen, we check
the full list again at every remaining step. A link to a file elsewhere
also requires full checks. In that case the original scaling problem can
return.

A file can keep its name while its contents change. We still read and
check the source bytes, including when reusing earlier work. See the
[worked restart and limits](spec/pipeline_v4/m3/authorization-scaling.md#what-one-command-can-share).

### What if one postcode has a lot of evidence?

The same problem can hide inside a single postcode. In one test, 1,000
properties shared a street and 1,000 separate road records supplied the name
Quay Road. We used to copy the whole list of names for every property. That
gave us **a million references** to sort through. We now collect the properties
for that street first and attach the 1,000 name records once. We still know
which properties voted and where every name came from.

We compared [all 46 output tables](https://github.com/jamiethompson/postcod.es/pull/60)
on five invented examples, including one where a property had two competing
street links. Every row matched. The test process used about 200 MB at its
peak, down from 965 MB. That includes the test code and excludes PostgreSQL.
We still need to measure how large a real street or postcode group gets.

Another trap comes at the end of the build. We can read source files in small
batches and still run out of memory if we collect every evidence record in a
list to calculate the final fingerprint. The order and exact bytes matter.
We can feed those bytes to the calculation a batch at a time, checking that
the resulting fingerprint and release identifier stay identical. We checked
that on two builds, one with 526 evidence records and one with 5,260. Within
each build the old and new calculations agreed. A particularly large postcode
or a single record listing thousands of links could still use substantial memory.

We check file count, record count and unusually large groups separately.
The [scale notes](agent/scale.md) explain what we have measured and which
limits remain open.

## How development and review fit together

GitHub issues define a bounded outcome and its acceptance criteria. A PR contains
the implementation, tests, relevant technical specification changes and an
explanation of the resulting behavior. Independent review checks the assumptions
as well as whether the tests pass. CI builds and tests an installed package, so
we can catch differences between a developer checkout and what we actually ship.

I own final integration and this guide. When a change alters the explanation,
counts, limitations or operating model, I update the relevant section before
integration. The guide should teach the current system, rather than accumulate
a diary of commits or repeat every test result.

For more detail, start with the [V4 documentation index](spec/pipeline_v4/README.md),
the [source audit](spec/pipeline_v4/m3/source-audit.md), or the
[implemented PostgreSQL build](spec/pipeline_v4/m2/README.md). The original
handover is preserved as historical source material; later accepted contracts
and implementation evidence record the decisions we actually follow.
