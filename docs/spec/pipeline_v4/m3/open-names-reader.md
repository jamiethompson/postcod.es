# Native Open Names reader

Owner: Alex. Delivery: [issue #44](https://github.com/jamiethompson/postcod.es/issues/44).
The reader in `pipeline/src/pipeline/v4/adapters/native_names.py` supports the
audited October 2026 CSV publication. Its packaged 819-member roster is copied
from the [captured archive directory](source-audit-evidence/OpenNames-opname_csv_gb-schema.json),
and tests compare that resource against the capture. This is a standalone decoder;
registry admission, source grants, byte reconciliation and native matching remain
separate acceptance gates.

The supplementary published [local-type vocabulary](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-technical-specification/code-lists/localtypevalue)
is pinned with its source URL, retrieval date and page digest in
`pipeline/src/pipeline/v4/contracts/native_open_names_local_types.json`.
Unknown classifications fail before payload retention, so a misspelled postcode
type cannot bypass postcode-specific checks. A postcode-shaped source identifier
also requires the Postcode classification; arbitrary place-name text alone is
never interpreted as a postcode. This supplements the metadata audit;
none of its original captures or manifest entries are changed.

The separate BOM-prefixed 34-column header is validated before any tile read.
Tiles are headerless: the first record is data. An optional initial UTF-8 BOM is
removed once per tile; the audited sample has one. Quoted commas, Unicode names
and quoted physical newlines preserve logical record numbering. Each logical
record has an explicit 64 KiB decoder limit, including all physical lines. This
is an implementation bound, not an observed supplier maximum. A malformed late
record fails with a redacted error; the reader itself does not admit its prefix.
The caller must bind member plus logical position into provenance and validate
the complete roster and every byte before admission.

The [publisher feature contract](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-technical-specification/feature-type/namedplace)
separates full postcode names from outward districts, and whole-road IDs from
nonpersistent section IDs. The decoder preserves both name slots, language tags,
native IDs and related spatial objects. It uses `RELATED_SPATIAL_OBJECT` for a
section's whole-road relationship; no USRN is manufactured. Other local types and
unused geographic context remain native evidence rather than new matching rules.
Postcode syntax uses the existing C0 grammar. Numbered roads remain explicitly
typed; decoding a route number never certifies a street name.

The [language values](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-technical-specification/code-lists/languagevalue)
and [feature types](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-technical-specification/code-lists/namedplacetypevalue)
are checked without translating unknowns into English. Published language tokens
`eng`, `cym`, `gla` become internal `en`, `cy`, `gd` once in this importer; a
supplied name with blank language becomes `und`. An absent alternative name
retains null alternative language. Original cells remain unchanged in evidence.
Blank optional names, districts and rectangles remain missing. The decoder
routes a row once, before building its retained fields. For a Postcode feature,
a nonblank alternative must agree with both the identifier and primary name
after normalization. A contradiction produces a redacted error on fresh intake
and replay. With no alternative, a BT primary or district retains the original
sanitized exclusion even if the supplied ID differs. Only the logical record
coordinate and exclusion metadata survive. Admitted postcode IDs must always
agree with the primary. Ordinary road and place names are outside this rule. Country is explicit GB context, never inferred from
an outward district. Its supplier meaning is within-or-nearest, so it does not
prove geographic containment or grant a territory right.

Points are integer metre coordinates. Rectangles, when present, must be complete
and ordered. Both use the inclusive supported [OS national-grid extent](https://github.com/OrdnanceSurvey/OS-British-National-Grids):
0–700000 m east and 0–1300000 m north. These delivery checks are not a claim about
the projection's mathematical domain or land/country membership. No coordinates
are inferred from names, districts or empty cells.

Invented fixtures prove the pinned header/roster, first-record preservation,
multiline positions, road-versus-section identity, postcode/district distinction,
BT payload removal, explicit country context, coordinate/language refusal,
pre-read contract gates and bounded malformed tails. Original data and the
historical combined derivative are unchanged. Repeated reads preserve row order
and native text; deterministic downstream duplicate resolution remains separate.
