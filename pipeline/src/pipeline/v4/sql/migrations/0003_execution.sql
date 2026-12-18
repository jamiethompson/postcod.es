-- Operational attempts and independently admitted immutable materializations.
CREATE SEQUENCE v4_meta.lease_fence_counter AS bigint;
ALTER TABLE v4_meta.attempt ADD COLUMN state text NOT NULL DEFAULT 'running'
    CHECK(state IN ('running','complete','failed','abandoned'));
ALTER TABLE v4_meta.attempt ADD COLUMN started_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE v4_meta.attempt ADD COLUMN ended_at timestamptz;
CREATE TABLE v4_meta.materialization (
    materialization_id uuid PRIMARY KEY, node_key v4_meta.digest REFERENCES v4_meta.node NOT NULL,
    run_id uuid NOT NULL, try_number integer NOT NULL,
    semantic_hash v4_meta.digest NOT NULL, lineage_hash v4_meta.digest NOT NULL,
    physical_hash v4_meta.digest NOT NULL, manifest jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(node_key,materialization_id),
    FOREIGN KEY(run_id,node_key,try_number) REFERENCES v4_meta.attempt
);
CREATE TABLE v4_meta.materialized_relation (
    materialization_id uuid REFERENCES v4_meta.materialization NOT NULL,
    role text NOT NULL, table_schema text NOT NULL CHECK(table_schema='v4_work'),
    table_name text NOT NULL, table_oid oid NOT NULL,
    schema_digest v4_meta.digest NOT NULL, row_count bigint NOT NULL CHECK(row_count>=0),
    semantic_hash v4_meta.digest NOT NULL, physical_hash v4_meta.digest NOT NULL,
    byte_count bigint NOT NULL CHECK(byte_count>=0),
    PRIMARY KEY(materialization_id,role), UNIQUE(table_schema,table_name)
);
CREATE TABLE v4_meta.materialization_incident (
    incident_id uuid PRIMARY KEY, node_key v4_meta.digest REFERENCES v4_meta.node NOT NULL,
    materialization_id uuid REFERENCES v4_meta.materialization,
    code text NOT NULL CHECK(code IN ('cache_integrity_mismatch','determinism_incident')),
    receipt jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE v4_meta.node_admission (
    node_key v4_meta.digest PRIMARY KEY REFERENCES v4_meta.node,
    materialization_id uuid NOT NULL,
    state text NOT NULL CHECK(state IN ('admitted','quarantined')),
    incident_id uuid REFERENCES v4_meta.materialization_incident,
    FOREIGN KEY(node_key,materialization_id) REFERENCES v4_meta.materialization(node_key,materialization_id)
);
CREATE TRIGGER materialization_immutable BEFORE UPDATE OR DELETE ON v4_meta.materialization
FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER materialized_relation_immutable BEFORE UPDATE OR DELETE ON v4_meta.materialized_relation
FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
CREATE TRIGGER materialization_incident_immutable BEFORE UPDATE OR DELETE ON v4_meta.materialization_incident
FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
REVOKE ALL ON ALL TABLES IN SCHEMA v4_meta FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA v4_meta FROM PUBLIC;
ALTER TABLE v4_meta.run ADD COLUMN resumed_from uuid REFERENCES v4_meta.run;
CREATE TABLE v4_meta.run_node (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid REFERENCES v4_meta.run NOT NULL, node_role text NOT NULL,
    node_key v4_meta.digest NOT NULL, materialization_id uuid NOT NULL,
    decision text NOT NULL CHECK(decision IN ('materialized','verified_reuse','replayed','recovered')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(node_key,materialization_id) REFERENCES v4_meta.materialization(node_key,materialization_id)
);
CREATE TRIGGER run_node_immutable BEFORE UPDATE OR DELETE ON v4_meta.run_node
FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
REVOKE ALL ON v4_meta.run_node FROM PUBLIC;

-- Retain the exact unpublished candidate identity for a completed private build.
ALTER TABLE v4_meta.run ADD COLUMN candidate_release_id v4_meta.digest REFERENCES v4_meta.release;

-- Exact parent replicas consumed by each immutable physical materialization.
CREATE TABLE v4_meta.materialization_parent (
    materialization_id uuid REFERENCES v4_meta.materialization NOT NULL,
    parent_role text NOT NULL, parent_node_key v4_meta.digest NOT NULL,
    parent_materialization_id uuid NOT NULL,
    PRIMARY KEY(materialization_id,parent_role),
    FOREIGN KEY(parent_node_key,parent_materialization_id)
        REFERENCES v4_meta.materialization(node_key,materialization_id)
);
CREATE TRIGGER materialization_parent_immutable BEFORE UPDATE OR DELETE ON v4_meta.materialization_parent
FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only();
REVOKE ALL ON v4_meta.materialization_parent FROM PUBLIC;
