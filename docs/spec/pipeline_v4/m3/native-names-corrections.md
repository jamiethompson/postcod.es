# Native Names corrections

Postcode alternative labels must normalize to the primary postcode and identifier
before territory routing. With no second spelling, a BT primary retains the
existing sanitized exclusion even if the ID differs. Admitted rows reject
blank primary names and orphan tags with redacted errors. Untagged whitespace
alternatives are absent in typed data but preserved raw on admitted records.

Selection considers usable named labels before route-only alternatives. An explicit
pair uses the bytewise minimum normalized usable label as its preference-independent
key. A monolingual witness joins only the unique supplied pair on the same whole
road. An unrelated name remains a conflict. Multiple different pair claims remain
conflicting by emitting their explicitly supplied usable slots, without inferring
transitive translation. Preference changes display, never the normalized pair key.
Existing E grouping and ranking therefore retain identity and share tie order.

Two translated observations that reverse the primary and alternative slots
keep both selection records. A single-slot witness attaches once to a
deterministic orientation of the pair. Its own original record remains
traceable. Scope is one USRN and whole-road identifier. The same spelling on
another road cannot supply a missing translation.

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

R8 corrections: pair compatibility is checked across every whole-road claim for
one USRN before reducing labels to a match key. Incompatible explicit pairs
remain conflicting even when their preferred display label matches. No shared
label establishes transitive equivalence. Single-label witnesses are identified
by distinct eligible labels, so an unusable route alternative cannot override a
paired display; merging witnesses remains confined to their original whole road.
Original source slots and source parents remain available through provenance.

The scan builds pair sets once per joined row and adds no per-group database
calls or pairwise comparisons. Memory remains bounded by the existing batch and
largest USRN group; national group skew and memory acceptance remain unknown.

When compatible explicit pairs occur on several roads for one USRN, each road
chooses its own deterministic paired witness orientation. Eligible single-label
observations attach only to that road's witness. A map of road targets is built
once, followed by one witness scan; no road rescans the USRN group. This also
covers identical pairs supplied with reversed slots and preserves each road's
separate source-parent set.
