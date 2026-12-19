# Native road geometry projection checkpoint

Part of [native domain integration #50](https://github.com/jamiethompson/postcod.es/issues/50).
N accepts the exact canonical `geometry_ewkb` already validated and admitted by
the native Open Roads GeoPackage intake. The input's pinned parser descriptor
selects this path; the presence of an arbitrary field does not select an adapter.
The original fixture WKT path retains its existing PostGIS validation.

Previously N required a fixture-only `wkt` field, so an admitted native road
failed with `KeyError`. Native admission has already checked the actual layer,
EPSG:27700, two-dimensional nonempty valid LineString geometry, finite national
grid coordinates and complete WKB bytes. N retains that validated EWKB verbatim
without a second decode or text conversion. Intake verification and immutable
parent receipts remain the integrity boundary; this does not accept unvalidated
arbitrary geometry as a source.

The segment GUID and whole named-road TOID remain distinct. Unnamed and
route-number-only segments are retained with `eligible_name=false`; plausible
display labels use the existing Unicode name key. Original language tokens,
alternative labels, numbered-road TOIDs and native cells stay reachable through
the segment's source evidence. This projection does not infer a USRN, language,
postal street or temporal validity from a road's display label.

## Verification

`tests/test_v4_native_road_projection.py` builds invented native LineStrings in
both WKB byte orders, admits them through the actual I executor, and runs N on
those source tables. Each case retains three segments: unnamed, `A987`, and a
decomposed Unicode name. It checks exact EWKB equality, name quality, canonical
name keys, distinct identifiers, all three source parents, preserved supplier
facts and unchanged source-file bytes. A query guard fails if N attempts another
geometry decode or validity query. The source reader continues to reject
unsupported road geometry types; Open USRN's MultiLineString support is a
separate source contract.

Both byte-order cases reproduced the former missing-WKT failure. With the
projection applied, the native directory/property/road cases and M2 transform
suite pass **36 tests and 41 subtests in 22.96 seconds**, zero failures or skips,
using Python 3.15.0 and owned PostgreSQL 18.2/PostGIS 3.6.2. This is source-module
component evidence; installed acceptance of the changed N runtime is separate.
The display value uses the existing NFC typed representation while original
decomposed text remains in the lossless native-cell evidence. This is a
bounded component checkpoint; full native builds remain explicitly refused
until name/language integration, temporal alignment and positive end-to-end
support are verified. A plausible segment label alone does not establish an
eligible property vote. No new relation, migration, geometry dependency or
configuration switch is introduced. N's code fingerprint changes, so its
dependent descriptors must be resolved again; original input and intake
identities are unchanged.
