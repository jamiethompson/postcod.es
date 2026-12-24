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

For eligible observations sharing one match key, E carries each observation's
language with its display and applies the configured N language order before the
existing bytewise spelling and evidence tie-break. Thus a monolingual English
observation on another road cannot displace an explicitly supplied Welsh display
when Welsh is preferred. Unknown or unlisted languages follow listed languages.
This chooses among supplied labels; it neither invents a translation nor moves
source evidence between roads. Candidate identity, support count and share are
unchanged. E remains dependent on the N node identity and its ordered preferences.
The existing grouped name stream gains one scalar per name and one constant-time
language lookup in its existing minimum scan; query counts and name fanout stay
unchanged (1,000 names for 1,000 properties by 1,000 roads). National skew and
memory acceptance remain unknown.
