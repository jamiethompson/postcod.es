# Native Names corrections

Postcode alternative labels must normalize to the primary postcode and identifier
before territory routing. With no second spelling, a BT primary retains the
existing sanitized exclusion even if the ID differs. Admitted rows reject
blank primary names and orphan tags with redacted errors. Untagged whitespace
alternatives are absent in typed data but preserved raw on admitted records.

Before choosing a match key, compare the explicit pairs on **all** whole roads
linked to a USRN. High Street paired with Stryd Fawr on one road and with
Stryd Newydd on another leaves the property in the total with no vote. The
shared English label proves no equivalence. Keep the supplied usable slots as
conflicting names in either language and either arrival order.

One compatible pair uses the bytewise minimum normalized eligible label as
its preference-independent key. A witness with only one distinct usable
label can support that pair on its own road. An extra A123 route slot
cannot change a Welsh display to English. An unrelated name still conflicts.
Keep each source record, including the original slots, through its parent links.

Reversed pairs retain both selection records. Choose a deterministic orientation
on each road to receive that road's single-label witnesses exactly once. Record
the pairs, single labels and road targets in linear passes over one USRN.
There is no search through every road for each witness and no query per group.
The largest USRN and its parent references still need to fit in memory.

Three equally supported streets leave one ten-thousandth to distribute.
High Street and Stryd Fawr share the normalized key HIGH STREET. They retain
rank 1 and share 0.3334 under English and Welsh preferences. Market Road and
Park Lane keep ranks 2 and 3 and receive 0.3333 each. Changing the preference
changes display and selection evidence. The three candidate IDs stay the same.
The build identity may change because the configuration and evidence changed.

An English route number cannot displace an eligible Welsh street label. When
both slots are route numbers, neither earns a vote. A third unrelated label or
overlapping, inconsistent pairs still prevent automatic selection. We retain
the existing [matching contract](../contracts/matching-v1.md) for genuine
conflicts. Unknown validity remains unresolved. The native build stays gated.

See [the growth checks](property-recovery-evidence.md) for duplicate-heavy
and many-road cases and the limits of the evidence.

## Choosing a display when several records agree on the key

One whole road supplies High Street and Stryd Fawr. A second road on the
same USRN supplies only High Street, perhaps with A123 in its spare slot.
Both support the same key. Welsh first must show Stryd Fawr. Previously
matching dropped the language and chose High Street by spelling. No
translation is inferred for the second road. Each keeps its original parent.

Matching now takes the first available language in the configured order,
then the bytewise spelling and evidence ID. A supplied language without
a preference follows all listed languages. An untagged native label keeps
`und`, which can itself be requested. The selected language and its one-based
`language_priority` are recorded in native support facts. Synthetic fixture
names have no supplied language and retain their original evidence bytes.

## Combining different street identifiers

A common sorting key cannot prove that two pairs are equivalent.
[Name selection](../../../../pipeline/src/pipeline/v4/engines/names.py) keeps
the smaller normalized key as `name_key` and the other in the optional
`quality.paired_name_key` for a usable pair. Ineligible alternatives such as
route numbers do not create a pair. The selected slots remain in their
original evidence. Matching carries the other key into the eligible support
facts only where a single consistent pair exists for that USRN.

[Ranking](../../../../pipeline/src/pipeline/v4/engines/ranking.py) considers
only supported streets at the same postcode. It indexes each explicit pair
by both of its labels in a grouped query. A single label may join a pair
only when exactly one distinct pair contains it. Duplicate or reversed
attestations of the same pair agree. One label shared by incompatible pairs
cannot connect them. Group by both keys before expanding property IDs and
select the display from the supported records by the existing preference.

Two USRNs can therefore keep separate votes even when the English display
on each is High Street. The different USRNs keep their candidate identities
distinct. A lone untagged Stryd Fawr can instead support an unambiguous
High Street / Stryd Fawr pair. The merged candidate retains both supporting
claims, `multiple_ids` and a null public USRN. The selected language never
changes the vote counts. The [database cases](../../../../tests/test_v4_native_names_voting.py)
cover Welsh and Scottish Gaelic in both source and preference orders.

Changing the ordered preferences changes the Names node key. Matching,
spatial checks, ranking and lookup depend on that key. The planning test
verifies invalidation without adding a second language setting. Native
evidence digests can change because the selected display is now explained.

The language order is built once per matching stage. The grouped name
query carries one optional paired key per street. The shared-street test
still reads 1,000 names for 1,000 properties and 1,000 road records. Ranking
considers at most two labels per paired support before expanding property
IDs. It adds no
round trips per street. The size of the largest group and possible database
spill on national data remain unknown.
