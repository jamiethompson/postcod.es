"""Identify an unpublished fixture candidate from verified materialized outputs."""
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import canonical as c
from .capabilities import fixture_capabilities
from .errors import require
from .identity import identity_digest


def coverage_digest(conn, lineage_table):
    """Hash the canonical lineage array with bounded client buffering."""
    import hashlib
    digest = hashlib.sha256()
    digest.update(b"[")
    with conn.cursor(name="v4_candidate_coverage", row_factory=dict_row) as cursor:
        cursor.itersize = 512
        cursor.execute(sql.SQL('SELECT * FROM {} ORDER BY record_id COLLATE "C"').format(
            sql.Identifier(*lineage_table)))
        separator = b""
        for row in cursor:
            digest.update(separator)
            digest.update(c.canonical_bytes(row))
            separator = b","
    digest.update(b"]")
    return digest.hexdigest()


def candidate_identity(conn, lock, result):
    """Caller holds current grants and verifies all output handles in this transaction."""
    require(lock["profile"] == "fixture" and result["published"] is False)
    nodes = {node["role"]: node for node in result["nodes"]}
    from .planner import build_plan
    expected = {node["role"]: node["node_key"] for node in build_plan(lock, environment="lab", grants_current=True)["nodes"]}
    require({role: node["node_key"] for role, node in nodes.items()} == expected,
            "cache_integrity_mismatch", "Candidate roots do not match the supplied executable lock.",
            "Rebuild and inspect the exact reviewed lock graph.", 4)
    require(len(nodes) == len(result["nodes"]) and set("DUNOESRL") <= nodes.keys())
    outputs = nodes["L"]["outputs"]
    require(set(outputs) == {"capabilities", "directory", "lineage", "notices", "street"})
    def rows(role):
        output = outputs[role]
        with conn.cursor(row_factory=dict_row) as cursor:
            return cursor.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(output["table_schema"], output["table_name"]))).fetchall()
    lineage = outputs["lineage"]
    descriptor = fixture_capabilities(lock, coverage_evidence_digest=coverage_digest(
        conn, (lineage["table_schema"], lineage["table_name"])))
    require(sorted(rows("capabilities"), key=lambda row: row["domain"]) == descriptor["domains"],
            "schema_mismatch", "Materialized capability rows disagree with their full descriptor.", "Rebuild the candidate from its reviewed lock.")
    claim = {"schema": "v4.release/1", "lock_digest": lock["lock_digest"],
             "contract_digest": descriptor["contract_digest"], "scoring_digest": lock["config"]["R"]["parameters"]["scoring_rules_digest"],
             "policy_digest": c.canonical_digest(lock["policy"]), "capability_digest": c.canonical_digest(descriptor),
             "special_cases_digest": lock["config"]["D"]["parameters"]["special_cases_digest"], "calibration_digest": None,
             "roots": [{"role": role, "node_key": nodes[role]["node_key"]} for role in sorted("DUNOESRL")],
             "outputs": [{key: outputs[role][key] for key in ("role", "schema_digest", "semantic_sha256", "row_count")}
                         for role in sorted(outputs)]}
    release_id = identity_digest(claim)
    evidence = {"schema": "v4.fixture-build-evidence/1", "lock_digest": lock["lock_digest"],
                "roots": claim["roots"], "outputs": claim["outputs"], "production_scope_eligible": False,
                "checks": ["current_grants", "physical_relations", "source_bytes", "typed_lineage_closure"]}
    retained = {"schema": "v4.unpublished-candidate/1", "release_claim": claim,
                "capability_descriptor": descriptor, "build_evidence": evidence}
    from .policy import check_time
    for grant in lock["grants"]:
        check_time(grant)
    conn.execute("""INSERT INTO v4_meta.release(release_id,scope,contract_digest,lock_hash,root_keys,projection_manifests,
        qa_report_digest,eligibility,calibration_claim_digest,sealed) VALUES(%s,%s,%s,%s,%s,%s,%s,'ineligible',NULL,false)
        ON CONFLICT(release_id) DO NOTHING""", (release_id, Jsonb(lock["scope"]), claim["contract_digest"], lock["lock_digest"],
                                              Jsonb(claim["roots"]), Jsonb(retained), c.canonical_digest(evidence)))
    saved = read_candidate(conn, release_id)
    require(saved["release_claim"] == claim and saved["capability_descriptor"] == descriptor,
            "cache_integrity_mismatch", "The existing candidate metadata differs from the verified build.", "Preserve and investigate the candidate record.", 4)
    return saved


def read_candidate(conn, release_id):
    """Read identity metadata only; this is neither physical verification nor activation."""
    c.digest(release_id)
    row = conn.execute("""SELECT dataset_version,scope,contract_digest,lock_hash,root_keys,projection_manifests,
        qa_report_digest,eligibility,calibration_claim_digest,sealed FROM v4_meta.release WHERE release_id=%s""", (release_id,)).fetchone()
    require(row is not None, "candidate_unavailable", "The unpublished candidate is not registered.", "Build the fixture candidate first.")
    version, scope, contract, lock_digest, roots, retained, evidence_digest, eligibility, calibration, sealed = row
    c.fields(retained, "schema release_claim capability_descriptor build_evidence")
    require(retained["schema"] == "v4.unpublished-candidate/1")
    claim, descriptor, evidence = retained["release_claim"], retained["capability_descriptor"], retained["build_evidence"]
    require(identity_digest(claim) == release_id and version == "v4_" + release_id[:24]
            and roots == claim["roots"] and contract == claim["contract_digest"] and lock_digest == claim["lock_digest"]
            and c.canonical_digest(descriptor) == claim["capability_digest"] and c.canonical_digest(evidence) == evidence_digest
            and descriptor["profile"] == "fixture" and scope["kind"] == "fixture" and c.canonical_digest(scope) == descriptor["scope"]["selection_digest"]
            and eligibility == "ineligible" and calibration is None and sealed is False,
            "cache_integrity_mismatch", "Unpublished candidate metadata is inconsistent.", "Preserve and investigate its identity and evidence.", 4)
    return {"release_id": release_id, "dataset_version": version, "release_claim": claim,
            "capability_descriptor": descriptor, "eligibility": eligibility, "sealed": False}
