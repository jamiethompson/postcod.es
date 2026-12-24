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
