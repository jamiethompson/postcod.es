# Understanding V4

This guide explains what postcod.es builds, how it reaches an answer, and how to
read the results. It assumes you are comfortable with code and databases, but
does not assume specialist knowledge of address datasets or data pipelines.

**Owner: Alex, lead developer.** I maintain this explanation alongside the code.
The detailed specifications remain the authority for exact rules; this guide is
the starting point for understanding those rules and their consequences.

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

As of **19 December 2026**:

- The complete PostgreSQL build works on small, invented test datasets. These
  fixtures exercise matching, ranking, evidence tracking and recovery.
- Readers for the supported native supplier formats are implemented. Native
  LIDS and ONS intake is merged. Names and spatial intake are under final review
  in [#51](https://github.com/jamiethompson/postcod.es/pull/51) and
  [#52](https://github.com/jamiethompson/postcod.es/pull/52).
- Connecting admitted native records to matching is still in progress under
  [#50](https://github.com/jamiethompson/postcod.es/issues/50), starting with
  [#53](https://github.com/jamiethompson/postcod.es/pull/53). Language selection
  and the dates behind property/street relationships need their own checks.
- Complete native builds remain blocked in the executable path. There is no
  accepted national V4 dataset or published V4 release yet.

Passing a small fixture proves a particular behavior. It does not establish
national coverage, national performance or permission to use a supplier's data.
The [M3 delivery issue](https://github.com/jamiethompson/postcod.es/issues/19)
holds the current implementation status and review evidence.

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

## What happens when a run fails

Imports are admitted transactionally: a failed member does not become a
partially accepted source. Successfully completed members can be checked and
reused on a later attempt. A resume is therefore more than starting at a saved
line number; it verifies what it is about to trust.

For example, the complete Names fixture has 819 tiles. The recovery test
deliberately changes the final tile during import. The first 818 completed tiles
remain available, the failing tile is rolled back, and a resumed run checks the
earlier work before completing the restored tile.

Reuse also checks current permission. A result does not remain usable merely
because a previous run was allowed to produce it. Damaged stored output causes
an integrity failure; explicit recovery must reproduce the expected answer and
evidence before a replacement is accepted. See the
[execution and recovery contract](spec/pipeline_v4/m2/execution.md) for the
commands and exact checks.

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
