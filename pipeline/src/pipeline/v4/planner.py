"""Whole-node intent graph. A plan never certifies physical objects or executes it."""
from __future__ import annotations

from . import canonical as c
from .errors import V4Error, require
from .identity import identity_digest
from .policy import PRODUCTS, rights_slice
from .relations import stage_schema_digest

DIRECT_PRODUCTS = {"D": {"onspd", "os_open_names"}, "U": {"nsul", "lids_11"},
                   "N": {"os_open_usrn", "lids_10", "os_open_names", "os_open_roads"}, "O": set()}
NODE_PARENTS = {"D": (), "U": (), "N": (), "O": (), "E": ("D", "U", "N", "O"),
                "S": ("E", "D"), "R": ("E", "S"), "L": ("D", "R")}
EXECUTABLE_PARENTS = {**NODE_PARENTS, "S": ("E", "D", "N"), "L": ("D", "U", "N", "O", "E", "S", "R")}
CACHE_FIELDS = "state envelope semantic_sha256 lineage_sha256 physical_sha256 storage_uri durability physical_state"


def cache_decision(key, envelope, records, *, upstream_missing):
    if records is None:
        return "miss", ["registry_not_checked"], ["catalogue_lookup", "physical_content", "logical_lineage"]
    require(isinstance(records, dict))
    if key not in records:
        return "miss", ["catalogue_missing"], ["physical_content", "logical_lineage"]
    record = records[key]
    c.fields(record, CACHE_FIELDS)
    for field in ("semantic_sha256", "lineage_sha256", "physical_sha256"):
        c.digest(record[field])
    c.text(record["storage_uri"])
    require(record["state"] in ("committed", "building", "failed", "invalidated"))
    require(record["durability"] in ("logged", "file", "unlogged") and record["physical_state"] in ("unchecked", "missing", "corrupt"))
    if identity_digest(record["envelope"]) != key or record["envelope"] != envelope or record["physical_state"] == "corrupt":
        raise V4Error("cache_integrity_mismatch", "A catalogue object conflicts with its pinned identity or integrity state.",
                      "Invalidate its influence closure and use an explicit clean rebuild.", 4)
    if record["state"] != "committed":
        return "miss", ["catalogue_not_committed"], ["physical_content", "logical_lineage"]
    if record["durability"] == "unlogged":
        return "miss", ["non_durable_object"], ["physical_content", "logical_lineage"]
    if record["physical_state"] == "missing":
        return "miss", ["physical_object_missing"], ["physical_content", "logical_lineage"]
    if upstream_missing:
        return "miss", ["ancestor_requires_rebuild"], ["physical_content", "logical_lineage"]
    return "reuse_pending_checks", ["semantic_identity_match", "rights_rechecked"], ["physical_content", "logical_lineage"]


def build_plan(value, *, environment, engine="postgres", cache_records=None, grants_current=False):
    from .manifest import is_executable, is_native_lids, is_native_ons, is_native_names, is_native_geopackage
    executable = is_executable(value)
    spatial = any(is_native_geopackage(item) for item in value['inputs'])
    native_intake_only = spatial or any(is_native_lids(item) or is_native_ons(item) or is_native_names(item) for item in value['inputs'])
    require(engine == "postgres", "unsupported_engine", "Only the PostgreSQL reference planning intent is defined.", "Use postgres; no second-engine parity has been established.")
    inputs = value["inputs"]
    require({item["envelope"]["product"] for item in inputs} == set(PRODUCTS),
            "required_part_missing", "The complete planning graph requires every base product role.", "Supply all seven approved product roles before planning.")
    grants = {grant["id"]: grant for grant in value["grants"]}
    grant_digests = {key: c.canonical_digest(grant) for key, grant in grants.items()}
    by_role = {item["role"]: item for item in inputs}
    nodes, index, influences = [], {}, {}
    def add(stage, role, dependencies, input_roles, config, purposes):
        entries = [rights_slice(grants[by_role[name]["grant_id"]], name,
                               by_role[name]["selection"]["fields"], value["scope"], purposes,
                               grant_digest=grant_digests[by_role[name]["grant_id"]])
                   for name in sorted(input_roles)]
        rights = {"schema": "v4.rights-slices/1", "entries": entries}
        if stage == "P":
            rights = {"schema": "v4.policy-closure/1", "policy": value["policy"], "grants": value["grants"]}
        envelope = {"schema": "v4.node/1", "stage": stage, "output_schema_digest": stage_schema_digest(stage),
                    "transform_digest": identity_digest(value["transforms"][stage]), "config_digest": c.canonical_digest(config),
                    "scope_digest": c.canonical_digest(value["scope"]), "rights_digest": c.canonical_digest(rights),
                    "dependencies": sorted(dependencies, key=lambda dep: dep["role"].encode()), "calibration_digest": None}
        key = identity_digest(envelope)
        if stage == "P":
            decision, reasons, pending = "recheck", ["current_rights_rechecked" if grants_current else "locked_grant_time_checked", "never_cached"], []
        else:
            missing = any(index[parent["role"]]["decision"] == "miss" for parent in dependencies if parent["kind"] == "node")
            decision, reasons, pending = cache_decision(key, envelope, cache_records, upstream_missing=missing)
        if not grants_current:
            reasons = [reason for reason in reasons if reason != "rights_rechecked"] + ["grant_registry_not_checked"]
            pending = pending + ["current_grant_state"]
        node = {"stage": stage, "role": role, "node_key": key, "envelope": envelope,
                "decision": decision, "reason_codes": sorted(reasons), "physical_checks": pending}
        nodes.append(node); index[role] = node; influences[role] = set(input_roles)
    raw_dependencies = [{"role": item["role"], "kind": "input", "key": item["input_id"]} for item in inputs]
    add("P", "P", raw_dependencies, set(by_role), {"lock_digest": value["lock_digest"]}, ())
    for item in inputs:
        role = "I:" + item["role"]
        config = {"stage": value["config"]["I"], "parser_digest": item["envelope"]["parser_digest"],
                  "mapping_digest": item["envelope"]["mapping_digest"], "selection_digest": item["envelope"]["selection_digest"]}
        add("I", role, [{"role": item["role"], "kind": "input", "key": item["input_id"]}], {item["role"]}, config,
            ("acquisition", "retention", "derivation"))
    for stage in ("D", "U", "N", "O", "E", "S", "R", "L"):
        parents = list((EXECUTABLE_PARENTS if executable else NODE_PARENTS)[stage])
        selected = DIRECT_PRODUCTS.get(stage, set())
        if stage == "S" and not executable:
            selected = {"os_open_roads"}
        parents += ["I:" + item["role"] for item in inputs if item["envelope"]["product"] in selected]
        deps = [{"role": parent, "kind": "node", "key": index[parent]["node_key"]} for parent in parents]
        closure = set().union(*(influences[parent] for parent in parents)) if parents else set()
        config = {"stage": value["config"][stage]}
        if stage in ("D", "U", "N", "O", "E"):
            config["as_of"] = value["as_of"]
        if stage == "S":
            config["engine"] = engine
        if stage == "L":
            config["notices"] = value["policy"]["notices"]
            config["attribution"] = sorted({grants[item["grant_id"]]["attribution"] for item in inputs})
        purposes = ("ranking",) if stage == "R" else ("public_lookup",) if stage == "L" else ("derivation",)
        add(stage, stage, deps, closure, config, purposes)
    return {"schema": "v4.plan/1", "lock_digest": value["lock_digest"], "environment": environment,
            "engine": engine, "status": "planned", "nodes": nodes,
            "execution_supported": executable and environment == "lab" and value["profile"] == "fixture" and not native_intake_only,
            "current_grant_state": "checked" if grants_current else "pending",
            "input_physical_checks": ["member_bytes", "csv_schema", "row_values_at_import"] + (["geopackage_schema", "geometry_crs"] if spatial else []),
            "reason_codes": ((["native_intake_only"] if native_intake_only else []) +
                             (["physical_validation_pending"] if executable else ["foundation_only", "physical_validation_pending"]))}
