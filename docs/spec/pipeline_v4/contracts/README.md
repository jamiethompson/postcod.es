# V4 working contracts · C0 v1

Status: implementation contract for review, 18 December 2026. These contracts resolve [C0 / issue #14](https://github.com/jamiethompson/postcod.es/issues/14); they do not implement V4 or approve a national source or release. The [dated decision](../decisions/2026-12-18-c0-v1.md) records rationale and changes from the preserved [handover r1](../handover/r1/README.md). Where they differ, these versioned working contracts govern the affected V4 implementation; V3 is unchanged.

Read in this order:

1. [Identity and encoding](identity-v1.md): input, node, candidate, release and receipt envelopes.
2. [Capabilities and resolution](resolution-v1.md): absence, availability and atomic read contract.
3. [Matching](matching-v1.md): uncertainty, conflict, denominators and optional site counts.
4. [Rights and revocation](rights-lifecycle-v1.md): pipeline boundary, safe deactivation and ownership.
5. [Territories and postal exceptions](territories-v1.md), with the [initial rule table](special-cases-v1.json).
6. [M1 concrete relation schemas](../m1/relations.md): typed logical streams and all five public view contracts.
7. [Acceptance cases](acceptance-v1.json) and [golden vectors](golden-v1.json).

Run the offline checks from the repository root:

```sh
python3 docs/spec/pipeline_v4/contracts/validate_vectors.py
```

The validator checks canonical bytes and hashes, identity dependencies, arithmetic, abstract resolver cases, fixture structure and local links. It neither imports pipeline code nor proves database, CLI, rights, national coverage or activation behavior. M1–M7 must reuse these vectors in their implementation tests and exercise the real CLI in disposable databases. Fixture grants and certificates are test data, never production authority.

Versioning: each `v1` schema has a closed field set; unknown or omitted required keys fail, and nullable fields must be explicit. Additive contract changes require a new schema identifier and reviewed migration. Existing source bytes, envelopes and sealed outputs are immutable. A new decision supersedes this version rather than rewriting historic identities.
