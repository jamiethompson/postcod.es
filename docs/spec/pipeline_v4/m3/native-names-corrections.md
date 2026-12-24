# Native Names corrections

Postcode alternative labels must normalize to the primary postcode and identifier
before territory routing. Blank primary names and orphan tags fail with redacted
errors; untagged whitespace alternatives are absent in typed data but preserved raw.

Selection considers usable named labels before route-only alternatives. An explicit
pair uses the bytewise minimum normalized usable label as its preference-independent
key. A monolingual witness joins only the unique supplied pair on the same whole
road. An unrelated name remains a conflict. Multiple different pair claims remain
conflicting by emitting their explicitly supplied usable slots, without inferring
transitive translation. Preference changes display, never the normalized pair key.
Existing E grouping and ranking therefore retain identity and share tie order.

Parsing inspects two slots per row. Pair collection and reconciliation visit each
joined row once, with bounded two-slot work; retained group signatures scale with
input. National relation buffering remains unresolved. Historical inputs total
26.76 GB across 18 files, LIDS approximately 43 million rows and Names 819 tiles;
actual distinct keys, maximum group size and fan-out remain unknown. Complete
native execution stays guarded. Temporal rules are unchanged.
