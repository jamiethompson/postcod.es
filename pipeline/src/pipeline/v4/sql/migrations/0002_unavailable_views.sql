-- Typed, unavailable M1 projections generated from relation-schemas-v1.json.

-- Publication is deliberately not implemented in M1.

CREATE VIEW api_v4.postcode_lookup AS SELECT
    NULL::text AS "postcode_norm",
    NULL::text AS "postcode",
    NULL::text AS "status",
    NULL::text AS "territory",
    NULL::character(2) AS "country_iso2",
    NULL::character(3) AS "country_iso3",
    NULL::text AS "subdivision_code",
    NULL::text AS "introduced_ym",
    NULL::text AS "terminated_ym",
    NULL::numeric(9,6) AS "lat",
    NULL::numeric(9,6) AS "lon",
    NULL::integer AS "easting",
    NULL::integer AS "northing",
    NULL::text AS "grid_quality",
    NULL::text AS "place",
    NULL::text AS "place_type",
    NULL::text AS "place_toid",
    NULL::text AS "region_name",
    NULL::text AS "region_toid",
    NULL::text AS "county_unitary_name",
    NULL::text AS "county_unitary_toid",
    NULL::text AS "county_unitary_type",
    NULL::text AS "district_borough_name",
    NULL::text AS "district_borough_toid",
    NULL::text AS "district_borough_type",
    NULL::text AS "post_town",
    NULL::text AS "locality",
    NULL::boolean AS "street_enrichment_available",
    NULL::boolean AS "multi_street",
    NULL::text AS "street_state",
    NULL::text AS "decision",
    NULL::text[] AS "reason_codes",
    NULL::jsonb AS "streets_json",
    NULL::text[] AS "sources",
    NULL::text AS "dataset_version",
    NULL::uuid AS "produced_build_run_id"
WHERE false;

CREATE VIEW api_v4.postcode_street_lookup AS SELECT
    NULL::text AS "postcode_norm",
    NULL::text AS "postcode",
    NULL::integer AS "rank",
    NULL::text AS "candidate_id",
    NULL::text AS "street_name",
    NULL::bigint AS "usrn",
    NULL::text AS "confidence",
    NULL::numeric(20,4) AS "frequency_score",
    NULL::numeric(6,4) AS "support_share",
    NULL::bigint AS "property_count",
    NULL::bigint AS "independent_site_count",
    NULL::text AS "evidence_class",
    NULL::text[] AS "reason_codes",
    NULL::text AS "dataset_version",
    NULL::uuid AS "produced_build_run_id"
WHERE false;

CREATE VIEW api_v4.release_capability AS SELECT
    NULL::text AS "domain",
    NULL::text[] AS "territories",
    NULL::text AS "directory",
    NULL::text AS "directory_completeness",
    NULL::boolean AS "absence_claims",
    NULL::text AS "street_mode",
    NULL::text AS "evidence_completeness",
    NULL::text AS "coverage_evidence_digest",
    NULL::text[] AS "reason_codes",
    NULL::text AS "release_id",
    NULL::text AS "dataset_version"
WHERE false;

CREATE VIEW api_v4.notices AS SELECT
    NULL::text AS "notice_id",
    NULL::text AS "product",
    NULL::text AS "grant_digest",
    NULL::text AS "terms_uri",
    NULL::text AS "notice_text",
    NULL::text[] AS "copyright_years",
    NULL::text AS "release_id",
    NULL::text AS "dataset_version"
WHERE false;

CREATE VIEW api_v4.release_status AS SELECT
    'v4.active-state/1'::text AS "schema",
    a.environment AS "environment",
    a.generation AS "generation",
    a.availability AS "availability",
    a.active_release_id::text AS "active_release_id",
    NULL::text AS "dataset_version",
    a.capability_digest::text AS "capability_digest",
    a.verification_receipt_id::text AS "verification_receipt_id",
    a.effective_policy_digest::text AS "effective_policy_digest",
    a.health AS "health",
    a.eligibility AS "eligibility",
    a.reason_codes AS "reason_codes",
    a.revocation_receipt_id::text AS "revocation_receipt_id"
FROM v4_meta.active AS a WHERE a.environment='lab';

REVOKE ALL ON ALL TABLES IN SCHEMA api_v4 FROM PUBLIC;
