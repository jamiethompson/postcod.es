# Territories and evidence-backed exceptions · v1

Resolves C4/C6. Source: [territories r1](../handover/r1/07-territories.md) and [source handling](../handover/r1/04-sources.md). The [initial table](special-cases-v1.json) is versioned, digest-bound in every release and deliberately contains **no approved factual postal classifications**. It preserves the known syntax exception separately from unknown allocation/classification evidence.

## Table schema and rule precedence

`v4.special-cases/1` has exactly `schema`, `revision`, `syntax_rules`, `postal_rules`. Lists are sorted by unique `rule_id`. An enabled rule must have a bounded explicit selector: exact compact key or a complete content-addressed reviewed key set. Free-form regex routing exceptions are forbidden in v1. The standard postcode grammar is independently pinned by the routing contract. Rules must not override BT exclusion or an invalid source country mapping.

A syntax rule contains exactly `rule_id`, `postcode_norm`, `valid_from`, `valid_until`, `route`, `evidence`. Dates govern the rule version, not the postcode's allocation dates; null endpoint means no bound only for syntax rules. `route=SPECIAL`. `evidence` records `{kind,reference,sha256}`: a contract-syntax reference is allowed to justify recognition of a string, but cannot justify active status, a country, non-geographic status or streetlessness. The GIR0AA entry says only that this input is syntactically recognized. Look up its actual status in a permitted pinned directory. If present and no separate classification evidence exists, route SPECIAL/status-only: unavailable/manual with `status_only,review_required`, not an invented non-geographic fact.

A postal rule contains exactly `rule_id`, `selector` (`{kind:exact|key_set,value:text|digest}`), `classification` (`non_geographic|confirmed_streetless|unknown`), `decision` (`allow|review|deny`), `valid_from`, `valid_until`, `territory` (token or null), `directory_lifetime` (`{introduced_ym,terminated_ym}` or null), `evidence` (ordered references), `grant_digests` (sorted unique), `reviewer` (text or null). Evidence references contain `input_id`, `source_record_key`, `method_digest`, `claim_digest` and `permitted_purpose`; all are required. Unknown values remain null and decision review; an unknown or unreviewed entry never suppresses matching or creates a fact.

For an effective allow, both validity dates and directory lifetime must be known and compatible with as-of/current lifetime; at least one independently sufficient permitted claim and all its grant revisions must verify. Evidence must establish the classification for the entire selected postcode/lifetime, not merely one address. For key sets, every member must have matching evidence. An empty evidence list, unknown dates, unknown classification or missing reviewer blocks allow. Overlapping effective rules with inconsistent classifications are `special_case_conflict` at D (exit 2); do not choose by row order. Compatible duplicate evidence is deduplicated with parents retained. A reused postcode cannot inherit a predecessor lifetime's exception.

Order at intake is: rights selection → raw byte/schema validation → BT/country consistency exclusion → syntax/territory validation → permitted directory lifetimes → effective factual exception rules → matching eligibility. At resolution: character/length/grammar or syntax rule → BT denial → availability/capability → permitted directory membership and persisted classification. Missing name/property or a large-user flag does not establish either classification.

## Expected outcomes and data boundaries

| Evidence or input | Stage / exact outcome |
|---|---|
| GIR0AA syntax only, absent in an evidenced complete SPECIAL domain | Resolver unknown / `not_in_release`; no claim about current allocation |
| GIR0AA syntax only, found active in a permitted fixture directory | D SPECIAL; R unavailable/manual; `review_required,status_only` |
| A synthetic current postcode with valid non-geographic evidence | E/R not_applicable/manual, no streets; `non_geographic`; skip S even with nearby road |
| A synthetic current postcode with valid confirmed-streetless evidence | E/R not_applicable/manual, no streets; `no_named_street` |
| Large-user flag, no property, no supporting exception evidence | E/R insufficient/manual; `insufficient_evidence`; no postal fact inferred |
| Exception evidence from a prior reused lifetime | E rejects that evidence as `temporal_mismatch`; no automatic carry-over; current decision follows remaining evidence |
| Overlapping directory active histories | D `directory_lifetime_overlap`, exit 2; no candidate |
| BT prefix **or** N92000002 country in excluded intake | I excludes before commercial typed data; no membership keys/counts in commercial output |
| BT prefix with English country, or non-BT with NI country | I `territory_prefix_country_conflict`, exit 2; candidate blocked, sanitized diagnostic only |
| JE with M83000003, or IM with L93000001 | I `territory_prefix_country_conflict`, exit 2 |
| Unknown country code | I `territory_country_unknown`, exit 2; never default to GB |
| Active GY/JE/IM with permitted directory evidence | GG/JE/IM status available, street unavailable/manual; sentinel latitude 99.999999 nulls both coordinates |

Country mappings from r1 remain a release-specific adapter contract requiring source guide verification; this table does not grant permission to ingest them. Island inference must stop at GG/JE/IM, with no individual-island assignment from a prefix. `post_town` and `locality` stay null without independently permitted postal evidence.

A mixed-source BT row may be handled only under a previously approved acquisition/filtering/retention permission. If that permission is unknown, fail P before reading it (`grant_review_required`). For an approved synthetic intake failure, logs contain stage, source role and rule code, not the restricted postcode, UPRN, address, row dump or territory population count. Any retained original remains under its authorized isolated retention policy; do not silently copy it into quarantine. The aggregate “routing incident occurred” is sufficient to block the build.

M3/M5 must use invented, clearly fixture-only exception evidence. Production postal-rule entries remain empty until a reviewed permitted source claim is supplied. This is an explicit unknown, not a request to research or buy data as part of C0.
