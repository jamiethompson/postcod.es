# M1 isolated foundation

M1 implements the contract boundary for [policy and planning (#16)](https://github.com/jamiethompson/postcod.es/issues/16)
and [registry and CLI (#17)](https://github.com/jamiethompson/postcod.es/issues/17).
It follows the integrated [C0 contracts](../contracts/README.md) and
[M0 baseline](../m0/README.md). The supplied handover remains immutable reference
material; these working documents describe the implemented revision.

- [Policy, canonical identities and cache planning](policy-planning.md).
- [Logical relations and public projection schemas](relations.md).
- Registry, installation and CLI instructions are maintained with issue #17.

The supported M1 surface is `pipeline v4 doctor`, `migrate`, `lock` and `plan`.
The runtime uses the pinned Unicode 17 canonical contract. Database operations
require an explicit lab designation matching the actual cluster, database,
endpoint and role. V4 SQL is packaged separately and has its own checksummed
transactional ledger. Existing V3 commands, defaults, SQL discovery and local
source snapshots retain their original behavior.

Planning predicts whole-node reuse and records required physical validation;
it does not establish that a cached object is safe to execute or publish.
Scope, grant validity and semantically relevant input/configuration dependencies
remain explicit. A local fixture grant confers no real-source or production
permission. A planned node is not an executed transform.

The registry exposes the five named public view contracts and starts unavailable.
M1 does not ingest or materialize V4 evidence, seal a release, verify national
coverage, publish, roll back or revoke an active release. Those commands fail
explicitly until their milestone is implemented. No reader roles or live service
are provisioned by this foundation.

Validation combines frozen C0 vectors, malformed input/rights/cache cases,
installed CLI behavior, migration failure/concurrency tests in disposable
PostgreSQL/PostGIS, and the existing V3 regression suite. The linked delivery
issues and PRs bind actual commands and results to tested revisions. National
licensing, data quality, matching accuracy and production readiness are separate
gates and are not established by these fixture checks.
