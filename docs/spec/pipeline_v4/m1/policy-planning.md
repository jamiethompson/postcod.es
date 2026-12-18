# M1a · Input policy and planning

Issue [#16](https://github.com/jamiethompson/postcod.es/issues/16), owner Ada. Implementation base `95c32df4abf05dc590fbe7662e2e05f021150b7f`, branch `develop/v4-16-policy-planning`. The frozen [C0 contracts](../contracts/README.md) govern identities; the preserved handover remains unchanged. This foundation is separate from V3 and does not build, verify or publish a dataset.

The runtime canonical encoder is independent of the documentation validator and is checked against the frozen canonical bytes and hashes. It requires Unicode 17.0.0 when a V4 operation is used; importing the V4 namespace does not change V3's Python 3.11+ support. Duplicate keys, including NFC collisions, malformed Unicode, floating/exponential/nonfinite tokens and negative-zero integer tokens fail explicitly. Sealed canonical documents additionally require exact canonical bytes. Generic arrays preserve their declared order. Errors contain stable codes and operator recovery guidance without raw source values or local paths.

Resolution, policy, graph/cache planning and the final fixture evidence are added in the following M1a checkpoint. No production permission or materialized output is supplied by the canonical foundation alone.
