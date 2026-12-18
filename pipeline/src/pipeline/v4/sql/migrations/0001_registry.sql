-- The runner owns transaction control. No V3 schema is referenced or changed.
CREATE DOMAIN v4_meta.digest AS text CHECK (VALUE ~ '^[0-9a-f]{64}$');
CREATE TABLE v4_meta.grant_record (
    grant_id text NOT NULL, revision text NOT NULL CHECK(revision <> ''),
    scope jsonb NOT NULL, purposes jsonb NOT NULL, territories text[] NOT NULL,
    effective_from timestamptz NOT NULL, effective_to timestamptz,
    decision text NOT NULL CHECK(decision IN ('allow','review','qa_only','deny','revoked')),
    terms_digest v4_meta.digest NOT NULL, reviewer text NOT NULL, record jsonb NOT NULL,
    grant_digest v4_meta.digest NOT NULL UNIQUE, revoked boolean GENERATED ALWAYS AS (decision='revoked') STORED,
    UNIQUE(grant_id,revision,grant_digest),
    PRIMARY KEY(grant_id,revision), CHECK(effective_to IS NULL OR effective_to > effective_from)
);
-- Explicit reviewed current pointer; revision strings have no implied ordering.
CREATE TABLE v4_meta.grant_current (
    grant_id text PRIMARY KEY, revision text NOT NULL, grant_digest v4_meta.digest NOT NULL,
    FOREIGN KEY(grant_id,revision,grant_digest)
        REFERENCES v4_meta.grant_record(grant_id,revision,grant_digest)
);
CREATE TABLE v4_meta.source_file (
    input_id v4_meta.digest PRIMARY KEY, role text NOT NULL, member text NOT NULL,
    layer text, source text NOT NULL, source_release text NOT NULL,
    bytes bigint NOT NULL CHECK(bytes >= 0), member_hash v4_meta.digest NOT NULL,
    archive_hash v4_meta.digest, schema_digest v4_meta.digest NOT NULL, input_envelope jsonb NOT NULL
);
-- Input identity excludes rights. Lock membership binds the current reviewed
-- grant revision independently, so reacquisition/regrant never rewrites history.
CREATE TABLE v4_meta.input_lock (
    lock_digest v4_meta.digest PRIMARY KEY, manifest jsonb NOT NULL,
    profile text NOT NULL, scope jsonb NOT NULL
);
CREATE TABLE v4_meta.lock_input (
    lock_digest v4_meta.digest REFERENCES v4_meta.input_lock NOT NULL,
    role text NOT NULL, input_id v4_meta.digest REFERENCES v4_meta.source_file NOT NULL,
    grant_id text NOT NULL, grant_revision text NOT NULL, grant_digest v4_meta.digest NOT NULL,
    PRIMARY KEY(lock_digest,role), FOREIGN KEY(grant_id,grant_revision,grant_digest)
        REFERENCES v4_meta.grant_record(grant_id,revision,grant_digest)
);
CREATE TABLE v4_meta.run (
    run_id uuid PRIMARY KEY, profile text NOT NULL,
    checkout text NOT NULL CHECK(checkout ~ '^[0-9a-f]{40}$'), lock_hash v4_meta.digest REFERENCES v4_meta.input_lock NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(), ended_at timestamptz,
    machine_fingerprint jsonb NOT NULL, engine_fingerprint jsonb NOT NULL, actor text NOT NULL,
    state text NOT NULL CHECK(state IN ('pending','running','complete','failed')), error_code text,
    CHECK(ended_at IS NULL OR ended_at >= started_at)
);
CREATE TABLE v4_meta.node (
    node_key v4_meta.digest PRIMARY KEY, manifest jsonb NOT NULL,
    storage_uri text, durability text CHECK(durability IN ('logged','file','unlogged')), row_count bigint CHECK(row_count >= 0), byte_count bigint CHECK(byte_count >= 0),
    physical_hash v4_meta.digest, semantic_hash v4_meta.digest, lineage_hash v4_meta.digest, schema_digest v4_meta.digest NOT NULL,
    state text NOT NULL CHECK(state IN ('pending','complete','failed','invalid')),
    CHECK(state <> 'complete' OR (storage_uri IS NOT NULL AND durability IS NOT NULL AND row_count IS NOT NULL AND physical_hash IS NOT NULL AND semantic_hash IS NOT NULL AND lineage_hash IS NOT NULL))
);
CREATE TABLE v4_meta.edge (
    child_key v4_meta.digest REFERENCES v4_meta.node NOT NULL,
    parent_key v4_meta.digest REFERENCES v4_meta.node NOT NULL,
    parent_role text NOT NULL, PRIMARY KEY(child_key,parent_role), CHECK(child_key <> parent_key)
);
-- Serialized graph writes make the recursive cycle check valid across sessions.
CREATE FUNCTION v4_meta.prevent_cycle() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'V4 graph writes require read committed isolation';
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock(6925814439012042);
    IF TG_OP IN ('UPDATE','DELETE') AND EXISTS(SELECT 1 FROM v4_meta.node WHERE node_key=OLD.child_key AND state='complete') THEN
        RAISE EXCEPTION 'V4 completed node lineage is immutable';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    IF EXISTS(SELECT 1 FROM v4_meta.node WHERE node_key=NEW.child_key AND state='complete') THEN
        RAISE EXCEPTION 'V4 completed node lineage is immutable';
    END IF;
    IF EXISTS (WITH RECURSIVE ancestors(key) AS (
        SELECT NEW.parent_key UNION SELECT e.parent_key FROM v4_meta.edge e JOIN ancestors a ON e.child_key=a.key
    ) SELECT 1 FROM ancestors WHERE key=NEW.child_key) THEN
        RAISE EXCEPTION 'V4 graph cycle';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER edge_cycle BEFORE INSERT OR UPDATE OR DELETE ON v4_meta.edge
FOR EACH ROW EXECUTE FUNCTION v4_meta.prevent_cycle();
CREATE TABLE v4_meta.attempt (
    run_id uuid REFERENCES v4_meta.run NOT NULL, node_key v4_meta.digest REFERENCES v4_meta.node NOT NULL,
    try_number integer NOT NULL CHECK(try_number > 0), heartbeat timestamptz NOT NULL,
    cache_decision text NOT NULL CHECK(cache_decision IN ('miss','reuse_pending_checks','recheck','verified_reuse')),
    timing jsonb NOT NULL, resource_metrics jsonb NOT NULL, error_code text, diagnostic_ref text, output_refs jsonb NOT NULL,
    PRIMARY KEY(run_id,node_key,try_number)
);
-- M1 reserves the lease contract; acquisition/heartbeat/fenced commits are M2.
CREATE TABLE v4_meta.lease (
    node_key v4_meta.digest PRIMARY KEY, run_id uuid NOT NULL, try_number integer NOT NULL,
    owner text NOT NULL, fence bigint NOT NULL CHECK(fence > 0),
    issued_at timestamptz NOT NULL, expires_at timestamptz NOT NULL,
    CHECK(expires_at > issued_at), FOREIGN KEY(run_id,node_key,try_number)
        REFERENCES v4_meta.attempt(run_id,node_key,try_number)
);
CREATE TABLE v4_meta.release (
    release_id v4_meta.digest PRIMARY KEY,
    dataset_version text GENERATED ALWAYS AS ('v4_' || left(release_id,24)) STORED UNIQUE,
    scope jsonb NOT NULL, contract_digest v4_meta.digest NOT NULL, lock_hash v4_meta.digest REFERENCES v4_meta.input_lock NOT NULL,
    root_keys jsonb NOT NULL, projection_manifests jsonb NOT NULL, qa_report_digest v4_meta.digest NOT NULL,
    eligibility text NOT NULL CHECK(eligibility IN ('eligible','ineligible','unknown')),
    calibration_claim_digest v4_meta.digest, sealed boolean NOT NULL DEFAULT false
);
CREATE TABLE v4_meta.verification_receipt (
    receipt_id v4_meta.digest PRIMARY KEY, release_id v4_meta.digest REFERENCES v4_meta.release NOT NULL,
    claim jsonb NOT NULL, checked_at timestamptz NOT NULL, actor text NOT NULL
);
CREATE TABLE v4_meta.revocation_receipt (
    receipt_id v4_meta.digest PRIMARY KEY, claim jsonb NOT NULL,
    recorded_at timestamptz NOT NULL, actor text NOT NULL
);
CREATE TABLE v4_meta.active (
    environment text PRIMARY KEY CHECK(environment='lab'), generation bigint NOT NULL CHECK(generation >= 0),
    availability text NOT NULL CHECK(availability IN ('available','unavailable')),
    active_release_id v4_meta.digest REFERENCES v4_meta.release, capability_digest v4_meta.digest,
    verification_receipt_id v4_meta.digest REFERENCES v4_meta.verification_receipt,
    effective_policy_digest v4_meta.digest NOT NULL,
    health text NOT NULL CHECK(health IN ('healthy','failed','unknown')),
    eligibility text NOT NULL CHECK(eligibility IN ('eligible','ineligible','unknown')),
    reason_codes text[] NOT NULL, revocation_receipt_id v4_meta.digest REFERENCES v4_meta.revocation_receipt,
    CHECK((availability='available' AND active_release_id IS NOT NULL AND capability_digest IS NOT NULL
        AND verification_receipt_id IS NOT NULL AND effective_policy_digest IS NOT NULL AND health='healthy' AND eligibility='eligible')
        OR (availability='unavailable' AND active_release_id IS NULL AND capability_digest IS NULL AND verification_receipt_id IS NULL))
);
-- Explicit initial deny-all policy (canonical claim documented with the bundle).
INSERT INTO v4_meta.active(environment,generation,availability,effective_policy_digest,health,eligibility,reason_codes)
VALUES('lab',0,'unavailable','870391f664b329995ee3f9f4e18a7e5933028436aebc47c6780ea683e9f3e741','unknown','unknown',ARRAY['lookup_unavailable']);
CREATE TABLE v4_meta.activation (
    activation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    environment text REFERENCES v4_meta.active NOT NULL, generation bigint NOT NULL,
    actor text NOT NULL, previous_release_id v4_meta.digest REFERENCES v4_meta.release,
    next_release_id v4_meta.digest REFERENCES v4_meta.release, receipt jsonb NOT NULL,
    reason text NOT NULL, activated_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(environment,generation)
);
CREATE FUNCTION v4_meta.append_only() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN RAISE EXCEPTION 'V4 immutable evidence'; END $$;
CREATE TRIGGER grant_record_immutable BEFORE UPDATE OR DELETE ON v4_meta.grant_record FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER source_file_immutable BEFORE UPDATE OR DELETE ON v4_meta.source_file FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER activation_immutable BEFORE UPDATE OR DELETE ON v4_meta.activation FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER verification_immutable BEFORE UPDATE OR DELETE ON v4_meta.verification_receipt FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER revocation_immutable BEFORE UPDATE OR DELETE ON v4_meta.revocation_receipt FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
REVOKE ALL ON ALL TABLES IN SCHEMA v4_meta FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA v4_meta FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA v4_meta REVOKE ALL ON TABLES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA v4_work REVOKE ALL ON TABLES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA v4_release REVOKE ALL ON TABLES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA api_v4 REVOKE ALL ON TABLES FROM PUBLIC;

CREATE FUNCTION v4_meta.protect_completed_node() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION 'V4 node mutation requires read committed isolation'; END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock(6925814439012042);
    IF OLD.state='complete' THEN RAISE EXCEPTION 'V4 completed node is immutable'; END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER completed_node_immutable BEFORE UPDATE OR DELETE ON v4_meta.node FOR EACH ROW EXECUTE FUNCTION v4_meta.protect_completed_node();
CREATE FUNCTION v4_meta.protect_sealed_release() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF OLD.sealed THEN RAISE EXCEPTION 'V4 sealed release is immutable'; END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER sealed_release_immutable BEFORE UPDATE OR DELETE ON v4_meta.release FOR EACH ROW EXECUTE FUNCTION v4_meta.protect_sealed_release();
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA v4_meta FROM PUBLIC;

CREATE TRIGGER input_lock_immutable BEFORE UPDATE OR DELETE ON v4_meta.input_lock FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER lock_input_immutable BEFORE UPDATE OR DELETE ON v4_meta.lock_input FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
