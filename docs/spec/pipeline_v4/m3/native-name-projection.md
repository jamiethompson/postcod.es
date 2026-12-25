# Native Open Names language projection checkpoint

Part of [native domain integration #50](https://github.com/jamiethompson/postcod.es/issues/50).
The importer translates published `eng`, `cym`, `gla` into the single internal
language vocabulary `en`, `cy`, `gd`. A supplied name with blank language is
`und` (undetermined), never inferred English. An absent alternative name retains
null alternative language. Exact supplier cells remain in source evidence.

N joins only whole `Named Road` records to admitted LIDS role 10 and USRN
identifiers. Road sections retain their explicit relationship in source evidence
but cannot provide whole-road labels. Numbered roads remain excluded from street
names. Two slots within one native Names record form an explicit source-backed
alias relationship; they produce one selected label for that record. A single-label witness can support a unique explicit pair on the same
USRN and whole road. Unrelated labels remain separate claims. See the
[selection and voting rules](native-names-corrections.md). The existing E conflict rule remains
responsible for withholding conflicting eligible names.

`N.languages` is now an ordered, nonempty, unique preference list drawn from
`en`, `cy`, `gd`, `und`; its default remains `["en"]`. Usable street labels take priority over route numbers. Among usable
slots, the first preferred language supplied wins. When both slots share that language, the primary
slot wins. Without a preferred language, the first usable slot wins. If both
slots are ineligible the evidence remains visible without a vote. This replaces the previous sorted-set configuration interpretation;
reversing preferences changes the canonical config identity and can change the
selected label. `selection.languages` describes input restrictions and retains
its existing sorted-set contract. It is not a display preference.

Each native derived name claim retains the two available slots, their languages,
the ordered preferences and selected slot, alongside all source/USRN/LIDS parents.
The selected name uses the existing Unicode normalization and suffix aliases.
Unknown native currentness and validity remain null; native quality has no
`contemporary_fixture` assertion. A plausible name alone cannot certify an
eligible current property vote. No new relation, migration or dependency is
introduced. Changed importer and N fingerprints require fresh descriptors and
invalidate the affected input/intake and N dependency closures respectively.
Original source bytes and the V3 comparison baseline remain unchanged.

## Bounded verification

`tests/test_v4_native_name_projection.py` resolves the mandatory full native tile
roster and explicitly materializes/reconciles one invented native tile through I,
plus fixture identifier/link inputs. It runs N with reversed English/Welsh
preferences, Gaelic and undetermined preferences, and a repeated identical run. Duplicate bilingual records retain every source
parent without adding another name claim.
It checks source cells, all parent roles, alias selection facts, independent
claims, unknown-language handling, excluded section/numbered-road labels, null
temporal claims and unchanged input hashes. Reversed parent and source-fetch order
retains identical canonical rows, evidence identities and lineage, including two
claims tied on USRN/display/TOID but with different slot-selection facts. Four
independent whole-road records produce four claims; duplicate bilingual records
share one claim with both parents. Each paired Welsh/English source record
produces one selected label, not two. Focused checks also cover absent alternatives,
supplied alternatives with unknown language, and primary-slot language ties. Before this change N always selected the primary label and asserted
English/current fixture semantics for native records.

This is source-module component evidence, not a complete-roster executor run,
installed-runtime acceptance, positive property-vote acceptance or national
coverage. Full native builds remain explicitly refused until temporal alignment
and positive end-to-end support are verified. The executor's exact fixture-default
configuration guard, including intake, remains unchanged; alternate preferences
are exercised only in the explicitly labelled N component invocation.

The native naming/intake, D/U/road projections, M2 transforms/contracts and
planning/resolver/relation regression checkpoint passed **104 tests and 237
subtests in 32.89 seconds**, zero failures/skips, on Python 3.15.0 with owned
PostgreSQL 18.2/PostGIS 3.6.2. The subsequent stronger source-order/tied-selection
fixture passed **3 tests and 7 subtests in 3.19 seconds**, zero failures/skips.
Frozen packaged C0 rule bytes remain unchanged.

The [independent naming review](native-name-review.md) records the installed R5
file verification, adversarial checks and remaining acceptance boundaries.
