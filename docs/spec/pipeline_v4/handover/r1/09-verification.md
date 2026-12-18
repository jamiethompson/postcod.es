# 09 · Prove the build is safe to use

[Start](README.md) · [Golden inputs](12-fixtures.md) · [Performance](08-performance.md) · [Release](10-release.md)

**Three questions must be measured separately.** Does a code exist in the chosen release? Does it have a defensible street suggestion? Is that suggestion right for the intended address? A database that always returns the closest road scores well only on the second question.

## Test pyramid

| Suite | Run when | Minimum evidence |
|---|---|---|
| Unit | Every change, offline | Manifest and path safety, encodings, version aliases, nulls, missing months, territory routing, name keys, role direction, policy, score arithmetic, ties, deterministic IDs |
| Contract | Every change | Exact column names, types, key order, migrations, input adapters, CLI JSON, error codes, output field allowlist, active/terminated and no-suggestion fixtures |
| Database integration | Every relevant change in a disposable PostGIS cluster | Fresh install and second migration, transaction boundaries, indexed radius, geometry controls, SQL constraints, access grants, completed/failed/restarted runs and empty results |
| Engine parity | Before choosing B and after dependency changes | Same input file hashes, same key sets, sorted semantic rows, lineage graph, source balance, output rank, fallback distances and exception reports |
| Regional | Per matching change | Closed subset including rural, Welsh bilingual, Scottish reuse, border, dense commercial, multi-street and non-geographic cases |
| National | Each candidate | Fresh and cached builds, comparisons, territory reconciliation, performance, withheld evidence and incident-free rollback rehearsal |

Run legacy tests too. Avoid network requests in CI. Keep optional multi-GB runs separate and explicit. A skipped database job must be visible and cannot earn a database pass. Use deterministic, generated inputs for geometry and hash tests.

## Compare in two phases

**Control.** Freeze one permitted population and matching rules. Align permissions, data dates, eligibility, weights, filters, spatial policy and known changes to the reference environment. Inspect V3 status and country mappings instead of assuming its `GB` flag defines Great Britain. Use the same supported directory keys on both sides. Compare common fields before new features. Record differences in physical record coordinates separately from semantic output.

**Candidate.** Introduce one intentional change per run. Preserve the control. Label differences for historical routing, removal of restricted data, unavailable road keys, spelling and aliases, property weighting, ties, spatial abstention, and share rounding. Use a full outer join over directory keys, then per-key street lists. Count added, lost, changed top, unchanged top with changed alternatives, renamed, status changes, newly declined and newly offered results. Attach before/after examples and explanations to every category. Unknown differences block promotion.

### Required aggregate queries

Within a private, read-only review session create or bind temporary views `qa_dir`, `qa_street` and `qa_gap` to **one** candidate. Bind through validated relation names, never an untrusted SQL suffix. The first two share the [projection schema](05-model.md). Build `qa_gap(postcode_norm, gap)` from the ordered rules below. It contains one diagnostic category per active ENG, WLS or SCT key without visible results, including postal exceptions in that population. The following checks run before any switch.

```sql
WITH sc AS (
  SELECT postcode_norm, count(*) AS choices
  FROM qa_street GROUP BY postcode_norm
)
SELECT d.territory, d.status, count(*) AS directory_rows,
       count(DISTINCT d.postcode_norm) AS unique_keys,
       count(sc.postcode_norm) AS with_choices,
       count(*) FILTER (WHERE d.decision = 'prefill') AS prefills,
       count(*) FILTER (WHERE d.decision = 'manual') AS manual,
       count(*) FILTER (WHERE sc.choices > 1) AS multiple
FROM qa_dir d LEFT JOIN sc USING (postcode_norm)
GROUP BY d.territory, d.status ORDER BY 1,2;

SELECT gap, count(*) AS missing_keys
FROM qa_gap GROUP BY gap ORDER BY gap;

SELECT postcode_norm FROM qa_dir GROUP BY postcode_norm HAVING count(*) <> 1;
SELECT postcode_norm FROM qa_street GROUP BY postcode_norm
HAVING min(rank) <> 1 OR max(rank) <> count(*)
   OR count(DISTINCT rank) <> count(*) OR sum(support_share) <> 1.0000
   OR min(support_share) < 0 OR max(support_share) > 1
   OR count(DISTINCT candidate_id) <> count(*);

SELECT s.postcode_norm FROM qa_street s
LEFT JOIN qa_dir d USING (postcode_norm)
WHERE d.postcode_norm IS NULL OR d.status <> 'active'
   OR d.territory NOT IN ('ENG','WLS','SCT')
   OR d.dataset_version <> s.dataset_version;
```

The final three result sets must be empty. Enforce non-null keys, rank, numeric shares, versions and candidate IDs independently. Rebuild the ordered JSON and source lists from relational data and compare field for field. Test that the selected rank matches what clients see. A set of rows can have the correct sum and still present the wrong street.

### Count each missing key once

Create the diagnostic partition by taking the furthest **defensible** step reached by any of a postcode's properties. Keep secondary reasons separately. Use left joins so a missing input cannot erase the denominator.

| Ordered test for active GB keys with no visible result | Primary gap | Investigate |
|---|---|---|
| Confirmed postal exception, street not applicable | `not_applicable` | Verify evidence. Report separately. |
| No property with this postcode | `no_property` | NSUL part list, Code-Point vintage, new allocations |
| Property exists, no usable current street link | `no_link` | Relationship 11 direction, mismatched dates, multi-ID conflicts |
| Street link exists, no usable name | `no_name` | Whole-road links, 8/12 pilot, missing USRNs, route-only labels |
| A name exists but every path was rejected | `withheld` | Explicit conflict, date, territory and evidence rules |
| A permitted displayable result should survive | `lost_output` | Trace projection, joins and ranking. Any positive count fails the build. |

Check `sum(gap counts) + with_choices = active GB keys`. For this reconciliation include every active GB key, including `not_applicable`. Rate denominator exceptions must have an evidenced reason. For each country and postcode area report the raw numbers alongside rates. Count GG, JE, IM separately. Never derive a BT percentage in `gb_open`. Never mix V3 total rows with current active GB matches.

## Measure accuracy without leaking test data

1. Reserve an evaluation set by site, postcode and source family **before** tuning. Keep a final blind partition. Obtain authorised independent street truth, including all acceptable street aliases where possible. Record the permitted use, observation period, verifier and whether a street is present. One business address proves one positive. It cannot disprove every other street at that postcode.
2. Stratify by nation, urban/rural, residential/commercial, new/reused codes, bilingual, multi-street, no known street, evidence tier and low-coverage areas. Sample deterministically using a frozen, independently recorded seed. Deduplicate correlated businesses and source families. Include non-results. Use appropriate sampling weights for national estimates. A convenience sample must be labelled.
3. Measure raw live coverage, coverage among independently confirmed street-bearing keys, top-one correctness on labelled suggestions, any-correct-choice recall, manual rate, prefill eligibility, prefill precision and false suggestions on confirmed streetless codes. Distinguish a valid street at a postcode from the intended customer's street. Only independently observed intended addresses can validate automatic filling. Report unlabelled counts and uncertainty separately. Never score an unreviewed case as correct.
4. Record the paired change in correct, wrong and declined answers over the same untouched evaluation keys. Freeze a new holdout if its labels have influenced decisions. A postcode reused after the truth observation needs fresh evidence.

### Proposed promotion policy

These are conservative engineering defaults for review. The historic 98% named-street coverage and 99% automatic-selection accuracy are aspirations. They have no evidential value until measured.

- **Always block** for unauthorised influence, missing attribution, schema/data loss, missing required part, unsupported territory leakage, unresolved routing incidents, non-reproducible answers, lost output, invalid ranks, broken provenance, stale or mismatched projections, failed recovery, or unexplained regressions.
- **Require review** for any lost or changed top result outside the declared change set, any unexplained status change, or a drop over 0.5 percentage points in any country's raw coverage on the same population. A documented safety correction can justify a coverage loss. Record the rule and rationale, then rerun verification.
- **Offer mode** can be demonstrated in staging without calibration. Public suggestion release needs representative, independently adjudicated results and a recorded product acceptance decision. Until then keep it in the lab. If data supports only directory lookup, label that reduced product separately and obtain the owner's agreement.
- **Prefill mode** stays off until an unchanged rule on the proposed release passes an independent gate per enabled stratum. Proposed minimum is a 95% Wilson lower bound of 99% on correct prefill-eligible intended addresses. Use independent, unweighted cases for this test or obtain a design-appropriate interval. With zero errors, 381 independent cases just clear that bound. A stratum with insufficient evidence remains offer-only. Never extrapolate to an untested nation or evidence type.

For simple independent binomial samples use this reference function. Do not round before applying a threshold.

```python
from math import sqrt

def lower95(correct, total):
    if not (0 <= correct <= total) or total == 0:
        raise ValueError("A non-empty valid sample is required")
    z = 1.959963984540054
    p = correct / total
    return (p + z*z/(2*total) - z*sqrt(p*(1-p)/total + z*z/(4*total**2))) / (1+z*z/total)

assert lower95(380, 380) < 0.99 <= lower95(381, 381)
```

Bind a certificate to the pre-decision evidence hashes, rule revision, proposed eligibility population, strata, period, evaluator and expiry. Store the signed decision outside the rule inputs that it evaluates. Include its digest in R and in the release ID so enabling it creates a new verified candidate. Verify that the enabled keys equal the approved subset.

## Sign the evidence

Produce a machine-readable report with the stable release ID, lock digest, run IDs, evidence hashes, check IDs, numerator, denominator, scope, status, defects and effective policy. Include a concise Markdown summary using [14](14-evidence.md). Only a privileged verifier may mark a release eligible. Recheck rights, identity, expiry, immutable projection hashes and target scope at activation.
