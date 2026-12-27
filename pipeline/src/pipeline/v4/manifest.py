"""Strict local roster resolution; source content is never rewritten."""
from __future__ import annotations

from bisect import bisect_left
from copy import deepcopy
import errno
import hashlib
from importlib.resources import files
import os
from pathlib import Path
import re
import stat
import unicodedata
from urllib.parse import urlsplit

from . import canonical as c
from .errors import V4Error, require
from .identity import FIELDS, STAGES, identity_digest, text_set, validate_envelope
from . import policy as rights
from . import csv_parser

CONFIG_PARAMETERS = {"P": "", "I": "", "D": "territory_rules_digest special_cases_digest", "U": "conflict_policy",
                     "N": "aliases languages", "O": "enabled", "E": "conflict_rules_digest",
                     "S": "radius_m crs", "R": "prefill_enabled scoring_rules_digest", "L": "contract_digest"}
WRAPPER_FIELDS = "role input_id envelope acquisition grant_id selection parser mapping"
FIXTURE_ADAPTERS = {"onspd": "fixture_directory.py", "nsul": "fixture_properties.py",
                    "lids_11": "fixture_properties.py", "lids_10": "fixture_names.py",
                    "os_open_names": "fixture_names.py", "os_open_usrn": "fixture_names.py",
                    "os_open_roads": "fixture_roads.py"}
STAGE_MODULES = {"P": ("policy.py",), "I": ("csv_parser.py", "native_lids_intake.py", "native_ons_intake.py", "native_names_intake.py", "native_geopackage_intake.py", "engines/ingest.py"),
                 "D": ("engines/directory.py",), "U": ("engines/support.py",),
                 "N": ("engines/names.py",), "O": (), "E": ("engines/evidence.py",),
                 "S": ("engines/spatial.py",), "R": ("engines/ranking.py",),
                 "L": ("engines/projection.py", "engines/closure.py", "capabilities.py", "candidate.py")}
MODULE_PREFIX = "pipeline/src/pipeline/v4/"


def sha256_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def parser_descriptor():
    return {"schema": "v4.parser/1", "implementation": "csv-utf8/1",
            "code_sha256": semantic_module_digest("pipeline/src/pipeline/v4/csv_parser.py")}


def semantic_module_digest(identifier):
    """Semantic module IDs stay stable across checkout and wheel installation."""
    prefix = "pipeline/src/pipeline/v4/"
    supported = {"canonical.py", "identity.py", "policy.py", "csv_parser.py", "lineage.py", "relations.py",
                 "engines/common.py", "engines/postgres.py", "adapters/fixture.py", "adapters/fixture_common.py",
                 "adapters/native_lids.py", "adapters/native_ons.py", "adapters/native_names.py", "adapters/native_geopackage.py"}
    supported.update(name for modules in STAGE_MODULES.values() for name in modules)
    supported.update("adapters/" + name for name in FIXTURE_ADAPTERS.values())
    require(isinstance(identifier, str) and identifier.startswith(prefix) and identifier[len(prefix):] in supported,
            detail="Unknown semantic module identifier; external module paths are not trusted.")
    return _packaged_digest(identifier[len(prefix):])


def _packaged_digest(name):
    """Read pinned code and contracts without exposing installation paths."""
    try:
        data = files("pipeline.v4").joinpath(name).read_bytes()
    except OSError:
        raise V4Error("semantic_dependency_mismatch", "A required package resource is unavailable.",
                      "Restore the installed package or its pinned environment.") from None
    return hashlib.sha256(data).hexdigest()


def unicode_dependency():
    c.require_unicode()
    try:
        digest = sha256_file(Path(unicodedata.__file__))
    except OSError:
        raise V4Error("semantic_dependency_mismatch", "The Unicode implementation is unavailable.",
                      "Restore the pinned runtime.") from None
    return {"name": "unicode-data", "version": c.UNICODE_VERSION, "sha256": digest}


def default_transforms(config):
    """Descriptors for planning contracts; these are not executable stage engines."""
    descriptors = {}
    for stage in STAGES:
        modules = {"canonical.py", "identity.py"}
        if stage == "P":
            modules.add("policy.py")
        elif stage == "I":
            modules.add("csv_parser.py")
        code = [{"module": "pipeline/src/pipeline/v4/" + name,
                 "sha256": semantic_module_digest("pipeline/src/pipeline/v4/" + name)} for name in sorted(modules)]
        descriptors[stage] = {"schema": "v4.transform/1", "stage": stage,
                              "implementation": f"v4.planning-intent.{stage}/1", "code": code,
                              "semantic_dependencies": [unicode_dependency()],
                              "rules_digest": c.canonical_digest(config[stage])}
    return descriptors


def fixture_parser_descriptor(product):
    """Bind only the typed adapter used by this product's source rows."""
    require(product in FIXTURE_ADAPTERS, detail="Unknown fixture product.")
    modules = {"csv_parser.py", "adapters/fixture.py", "adapters/fixture_common.py",
               "adapters/" + FIXTURE_ADAPTERS[product]}
    return {"schema": "v4.fixture-parser/1", "implementation": "typed-fixture-csv/1", "product": product,
            "code": [{"module": MODULE_PREFIX + name, "sha256": semantic_module_digest(MODULE_PREFIX + name)}
                     for name in sorted(modules)]}


def is_native_lids(item):
    return isinstance(item.get("parser"), dict) and item["parser"].get("schema") == "v4.native-lids-parser/1"


def is_native_ons(item):
    return isinstance(item.get("parser"), dict) and item["parser"].get("schema") == "v4.native-ons-parser/1"


def is_native_geopackage(item):
    return isinstance(item.get("parser"), dict) and item["parser"].get("schema") == "v4.native-geopackage-parser/1"


def native_geopackage_parser_descriptor(product):
    from .adapters.native_geopackage import expected_release
    from .native_geopackage_intake import SQLITE_ENCODING
    release = expected_release(product)
    modules = {"canonical.py", "adapters/native_geopackage.py", "native_geopackage_intake.py"}
    return {"schema": "v4.native-geopackage-parser/1", "implementation": "geopackage-audited-lines/1",
            "product": product, "release": release, "native_encoding": SQLITE_ENCODING,
            "code": [{"module": MODULE_PREFIX + name, "sha256": semantic_module_digest(MODULE_PREFIX + name)}
                     for name in sorted(modules)]}


def native_geopackage_mapping(product):
    from .adapters.native_geopackage import COLUMNS, expected_member
    _, layer = expected_member(product)
    key = COLUMNS[layer][0][0]
    return {"schema": "v4.mapping/1", "columns": [
        {"source": name, "target": name, "type": "sqlite_cell", "nullable": name != key}
        for name, _ in sorted(COLUMNS[layer])]}


def is_native_names(item):
    return isinstance(item.get("parser"), dict) and item["parser"].get("schema") == "v4.native-open-names-parser/1"


def native_names_parser_descriptor(header_sha256):
    c.digest(header_sha256)
    modules = {"identity.py", "adapters/native_names.py"}
    resources = ("contracts/native_open_names_local_types.json", "contracts/native_open_names_members.json")
    return {"schema": "v4.native-open-names-parser/1", "implementation": "open-names-october-2026-csv/1",
            "product": "os_open_names", "release": {"publication_month": "2026-10"},
            "header_member": "Doc/OS_Open_Names_Header.csv", "header_sha256": header_sha256,
            "code": [{"module": MODULE_PREFIX + name, "sha256": semantic_module_digest(MODULE_PREFIX + name)}
                     for name in sorted(modules)],
            "resources": [{"name": name, "sha256": _packaged_digest(name)}
                          for name in resources]}


def native_names_mapping():
    from .adapters.native_names import HEADER
    return {"schema": "v4.mapping/1", "columns": [
        {"source": name, "target": name, "type": "text", "nullable": False} for name in sorted(HEADER)]}

def native_ons_parser_descriptor(product):
    from .adapters.native_ons import expected_release
    release = expected_release(product)
    modules = {"identity.py", "adapters/native_ons.py"}
    return {"schema": "v4.native-ons-parser/1", "implementation": "ons-audited-csv/1",
            "product": product, "release": release,
            "code": [{"module": MODULE_PREFIX + name, "sha256": semantic_module_digest(MODULE_PREFIX + name)}
                     for name in sorted(modules)]}


def native_ons_mapping(product):
    from .adapters.native_ons import ONSPD_HEADER, NSUL_HEADER, expected_release
    expected_release(product)
    header = ONSPD_HEADER if product == "onspd" else NSUL_HEADER
    return {"schema": "v4.mapping/1", "columns": [
        {"source": name, "target": name, "type": "text", "nullable": False} for name in sorted(header)]}


def native_lids_parser_descriptor(product, versions_sha256):
    from .adapters.native_lids import expected_versions
    expected_versions(product)
    c.digest(versions_sha256)
    modules = {"canonical.py", "adapters/native_lids.py"}
    return {"schema": "v4.native-lids-parser/1", "implementation": "lids-december-2026-csv/1",
            "product": product, "versions_sha256": versions_sha256,
            "code": [{"module": MODULE_PREFIX + name, "sha256": semantic_module_digest(MODULE_PREFIX + name)}
                     for name in sorted(modules)]}


def native_lids_mapping():
    from .adapters.native_lids import HEADER
    return {"schema": "v4.mapping/1", "columns": [
        {"source": name, "target": name, "type": "text", "nullable": False} for name in sorted(HEADER)]}


def engine_dependency(fingerprint):
    c.fields(fingerprint, "postgres_version_num postgis_full_version server_encoding lc_collate lc_ctype")
    require(type(fingerprint["postgres_version_num"]) is int and fingerprint["postgres_version_num"] > 0)
    for name in ("postgis_full_version", "server_encoding", "lc_collate", "lc_ctype"):
        c.text(fingerprint[name])
    require(fingerprint["server_encoding"] == "UTF8", "semantic_dependency_mismatch",
            "The PostgreSQL reference engine requires UTF8.", "Create an isolated UTF8 database.")
    return {"name": "postgres-postgis", "version": str(fingerprint["postgres_version_num"]),
            "sha256": c.canonical_digest(fingerprint)}


def executable_modules(stage):
    return {MODULE_PREFIX + name for name in
            {"canonical.py", "identity.py", "lineage.py", "relations.py", "engines/common.py", "engines/postgres.py",
             *STAGE_MODULES[stage]}}


def executable_transforms(config, engine_fingerprint):
    """One concrete PostgreSQL fixture path, pinned to the actual server."""
    validate_config(config)
    dependency = engine_dependency(engine_fingerprint)
    return {stage: {"schema": "v4.transform/1", "stage": stage,
                    "implementation": f"v4.postgres-fixture.{stage}/1",
                    "code": [{"module": name, "sha256": semantic_module_digest(name)}
                             for name in sorted(executable_modules(stage))],
                    "semantic_dependencies": [dependency, unicode_dependency()],
                    "rules_digest": c.canonical_digest(config[stage])} for stage in STAGES}


def executable_config():
    from .capabilities import contract_digest, rule_digest
    config = default_config()
    for entry in config.values():
        entry["revision"] = "m2-postgres-fixture/1"
    config["D"]["parameters"] = {"territory_rules_digest": rule_digest("territories-v1.md"),
                                  "special_cases_digest": rule_digest("special-cases-v1.json")}
    config["E"]["parameters"]["conflict_rules_digest"] = rule_digest("matching-v1.md")
    config["R"]["parameters"]["scoring_rules_digest"] = rule_digest("matching-v1.md")
    config["L"]["parameters"]["contract_digest"] = contract_digest()
    return config


def is_executable(value):
    return all(value["transforms"][stage]["implementation"] == f"v4.postgres-fixture.{stage}/1" for stage in STAGES)


def input_for_node(lock, role):
    """Resolved locks are ordered by input role and grant ID before execution."""
    def find(entries, field, value):
        index = bisect_left(entries, value, key=lambda entry: entry[field])
        require(index < len(entries) and entries[index][field] == value,
                "provenance_broken", "An intake node has no matching input or grant.",
                "Check the original resolved lock and the recorded node role.", 4)
        return entries[index]

    require(isinstance(role, str) and role.startswith("I:") and len(role) > 2)
    item = find(lock["inputs"], "role", role[2:])
    return item, find(lock["grants"], "id", item["grant_id"])


def validate_execution(value, *, environment, engine_fingerprint, through="L"):
    """Run before touching source bytes or acquiring an execution lease."""
    require(is_executable(value), "execution_unsupported", "This lock contains planning intent only.",
            "Resolve a new explicit executable fixture lock; never rewrite an existing lock.")
    require(environment == "lab" and value["profile"] == "fixture" and value["scope"]["kind"] == "fixture",
            "target_scope_forbidden", "M2 executes synthetic fixtures in lab only.", "Use the isolated fixture profile.", 3)
    validate_transforms(value["transforms"], value["config"])
    expected = executable_config()
    for stage in STAGES:
        require(value["config"][stage]["parameters"] == expected[stage]["parameters"], "unsupported_policy",
                "M2 executes the reviewed fixture rules only.", "Use the reviewed fixture parameters; do not pin rules the engine ignores.", 3)
    dependencies = [engine_dependency(engine_fingerprint), unicode_dependency()]
    for descriptor in value["transforms"].values():
        require(descriptor["semantic_dependencies"] == dependencies,
                "semantic_dependency_mismatch", "The actual database differs from the pinned execution engine.",
                "Use the pinned engine or explicitly resolve a new reviewed lock.")
    grants = {grant["id"]: grant for grant in value["grants"]}
    for item in value["inputs"]:
        from .adapters.fixture import headers, mapping
        require(item["grant_id"] in grants, "grant_review_required", "A referenced grant is missing.",
                "Review the input grant.", 3)
        grant = grants[item["grant_id"]]
        product = item["envelope"]["product"]
        if is_native_geopackage(item):
            require(through == "I", "execution_unsupported", "Native GeoPackage currently supports intake only.",
                    "Use v4 ingest for invented native-format fixtures; matching is not implemented.")
            # The exact mapping, release, fixture authority and grant scope are
            # checked by validate_shared before any source access.
            require(value["as_of"] >= item["envelope"]["coverage"]["source_epoch"],
                    "temporal_alignment_unsupported", "The GeoPackage publication follows the requested as-of date.",
                    "Preserve the audited publication vintage.")
            continue
        if is_native_names(item):
            require(grant["fixture_only"] and item["envelope"]["publisher"] == "fixture",
                    "target_scope_forbidden", "Native Open Names execution currently requires invented fixture authority.",
                    "Use invented native-format fixtures; national source execution is not enabled.", 3)
            require(through == "I", "execution_unsupported", "Native Open Names currently supports intake only.",
                    "Use v4 ingest for invented native-format fixtures; later matching is not implemented.")
            require(item["mapping"] == native_names_mapping() and item["selection"] == {
                        "schema": "v4.selection/1", "fields": sorted(item["acquisition"]["expected_header"]),
                        "partitions": [], "languages": []}, "unsupported_adapter",
                    "Native Open Names requires the full audited mapping and selection.", "Select every audited native column.")
            require(value["as_of"] >= "2026-10-01", "temporal_alignment_unsupported",
                    "The Open Names publication follows the requested as-of date.", "Preserve the October publication vintage.")
            continue
        if is_native_ons(item):
            require(grant["fixture_only"] and item["envelope"]["publisher"] == "fixture",
                    "target_scope_forbidden", "Native ONS execution currently requires invented fixture authority.",
                    "Use invented native-format fixtures; national source execution is not enabled.", 3)
            require(through == "I", "execution_unsupported", "Native ONS currently supports intake only.",
                    "Use v4 ingest for invented native-format fixtures; later matching is not implemented.")
            require(item["mapping"] == native_ons_mapping(product) and item["selection"] == {
                        "schema": "v4.selection/1", "fields": sorted(item["acquisition"]["expected_header"]),
                        "partitions": [], "languages": []}, "unsupported_adapter",
                    "Native ONS requires the full audited mapping and selection.", "Select every audited native column.")
            require(value["as_of"] >= item["envelope"]["coverage"]["source_epoch"],
                    "temporal_alignment_unsupported", "The ONS publication follows the requested as-of date.",
                    "Preserve the exact publication and underlying source vintages.")
            continue
        if is_native_lids(item):
            from .adapters.native_lids import HEADER
            require(grant["fixture_only"] and item["envelope"]["publisher"] == "fixture",
                    "target_scope_forbidden", "Native LIDS execution currently requires invented fixture authority.",
                    "Use invented native-format fixtures; national source execution is not enabled.", 3)
            require(through == "I", "execution_unsupported",
                    "Native LIDS currently supports intake only; matching currentness is not implemented.",
                    "Use v4 ingest for invented native-format fixtures; do not build a native candidate yet.")
            require(item["mapping"] == native_lids_mapping() and item["selection"] == {
                        "schema": "v4.selection/1", "fields": sorted(HEADER), "partitions": [], "languages": []},
                    "unsupported_adapter", "Native LIDS requires the full audited mapping and selection.",
                    "Select all eight native LIDS columns.")
            coverage = item["envelope"]["coverage"]
            require(coverage == {"start": None, "end": None, "source_epoch": "2026-12-01"}
                    and value["as_of"] >= "2026-12-01", "temporal_alignment_unsupported",
                    "Native LIDS must retain its audited December source epoch.",
                    "Declare the actual source vintage; it does not establish current membership.")
            continue
        require(item["parser"] == fixture_parser_descriptor(item["envelope"]["product"]),
                "semantic_dependency_mismatch", "Executable input lacks its typed adapter descriptor.",
                "Resolve an executable fixture request.")
        require(item["mapping"] == mapping(product) and item["selection"] == {
                    "schema": "v4.selection/1", "fields": sorted(headers(product)), "partitions": [], "languages": []},
                "unsupported_adapter", "The typed fixture adapter does not implement this mapping or selection.",
                "Use the exact reviewed fixture mapping and full native header selection.")
        coverage = item["envelope"]["coverage"]
        require(coverage["source_epoch"] == value["as_of"][:7] + "-01"
                and coverage["start"] is None and coverage["end"] is None,
                "temporal_alignment_unsupported", "M2 requires contemporary fixture snapshots in the build's as-of month.",
                "Use the reviewed contemporary fixture; historical source alignment needs its own implementation.")


def default_config():
    tag = lambda name: c.canonical_digest({"schema": "v4.fixture-rule/1", "name": name})
    parameters = {"P": {}, "I": {}, "D": {"territory_rules_digest": tag("territories"), "special_cases_digest": tag("special-cases")},
                  "U": {"conflict_policy": "retain-unresolved/1"}, "N": {"aliases": [], "languages": ["en"]},
                  "O": {"enabled": False}, "E": {"conflict_rules_digest": tag("conflicts")},
                  "S": {"radius_m": "150.000", "crs": "EPSG:27700"},
                  "R": {"prefill_enabled": False, "scoring_rules_digest": tag("scoring")}, "L": {"contract_digest": tag("fixture-contract")}}
    return {stage: {"revision": "m1-planning/1", "parameters": parameters[stage]} for stage in STAGES}


def safe_path(root, relative):
    path, _ = _resolve_file(root.resolve(), relative)
    return path


def _resolve_file(resolved_root, relative):
    """Resolve the member strictly and use one stat for file type and identity."""
    c.relative_member(relative)
    try:
        path = (resolved_root / relative).resolve(strict=True)
        require(path.is_relative_to(resolved_root), "unsafe_path", "A local member escapes the declared root.", "Remove traversal or escaping symlinks.")
        metadata = path.stat()
    except (OSError, RuntimeError):
        raise V4Error("required_part_missing", "A declared local member is unavailable.", "Restore the exact pinned member under the data root.") from None
    require(stat.S_ISREG(metadata.st_mode), "required_part_missing", "A declared member is not a regular file.", "Restore the exact pinned member.")
    return path, metadata


def read_document(path):
    try:
        return c.loads(path.read_bytes())
    except OSError:
        raise V4Error("document_unavailable", "The declared document cannot be read.", "Restore the declared local document and its access permissions.") from None


def validate_config(config):
    c.fields(config, " ".join(STAGES))
    for stage, entry in config.items():
        c.fields(entry, "revision parameters"); c.text(entry["revision"])
        c.fields(entry["parameters"], CONFIG_PARAMETERS[stage])
        for field, value in entry["parameters"].items():
            if field.endswith("_digest"):
                c.digest(value)
            elif field in ("enabled", "prefill_enabled"):
                require(value is False, "unsupported_policy", "Optional observations and prefill are not implemented.", "Keep both disabled.", 3)
            elif field == "languages":
                require(isinstance(value, list) and bool(value)
                        and all(tag in ("en", "cy", "gd", "und") for tag in value)
                        and len(value) == len(set(value)),
                        detail="N languages must be ordered unique supported display preferences.")
            elif field == "aliases":
                text_set(value)
            elif field == "radius_m":
                require(isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]*)\.[0-9]{3}", value, re.ASCII) is not None)
            elif field == "crs":
                require(value == "EPSG:27700", "crs_mismatch", "Only the declared reference spatial CRS is supported.", "Use EPSG:27700 for the reference spatial intent.")
            else:
                c.text(value)


def validate_transforms(transforms, config):
    c.fields(transforms, " ".join(STAGES))
    executable = all(transforms[stage].get("implementation") == f"v4.postgres-fixture.{stage}/1" for stage in STAGES)
    # Re-read installed bytes on every check. Several stages pin the same
    # modules and Unicode library, so compare each against one fresh read.
    unicode_version = unicode_dependency()
    module_digests = {}
    dependencies = None
    for stage, descriptor in transforms.items():
        validate_envelope(descriptor)
        require(descriptor["schema"] == "v4.transform/1" and descriptor["stage"] == stage)
        require(descriptor["implementation"] == f"v4.{'postgres-fixture' if executable else 'planning-intent'}.{stage}/1",
                detail="A lock must use one supported transform family throughout.")
        require(descriptor["rules_digest"] == c.canonical_digest(config[stage]))
        if executable:
            actual = descriptor["semantic_dependencies"]
            require(len(actual) == 2 and actual[0]["name"] == "postgres-postgis" and actual[1] == unicode_version,
                    "semantic_dependency_mismatch", "Executable transforms must bind PostgreSQL/PostGIS and Unicode.",
                    "Resolve a new executable lock with the actual engine fingerprint.")
            require(dependencies is None or dependencies == actual, detail="Every stage must use the same pinned engine.")
            dependencies = actual
        else:
            require(descriptor["semantic_dependencies"] == [unicode_version],
                    "semantic_dependency_mismatch", "The pinned Unicode implementation does not match this runtime.", "Restore the pinned runtime or explicitly revise the semantic transform.")
        required = {"pipeline/src/pipeline/v4/canonical.py", "pipeline/src/pipeline/v4/identity.py"}
        if stage == "P":
            required.add("pipeline/src/pipeline/v4/policy.py")
        if stage == "I":
            required.add("pipeline/src/pipeline/v4/csv_parser.py")
        if executable:
            required = executable_modules(stage)
            require(required == {item["module"] for item in descriptor["code"]})
        else:
            require(required <= {item["module"] for item in descriptor["code"]})
        for item in descriptor["code"]:
            module = item["module"]
            if module not in module_digests:
                module_digests[module] = semantic_module_digest(module)
            require(module_digests[module] == item["sha256"], "semantic_dependency_mismatch",
                    "A pinned transform module has changed.", "Restore its pinned bytes or create a new reviewed transform descriptor.")


def _check_descriptor_digests(item, checked_names):
    """Reuse the first Open Names tile's three checks within this roster only."""
    for name in ("selection", "parser", "mapping"):
        descriptor = item[name]
        declared = item["envelope"][name + "_digest"]
        # Only compare after checking the field types on this tile. In
        # particular, Python equality alone cannot distinguish False from 0.
        if checked_names is not None and checked_names.get(name) == (descriptor, declared):
            continue
        require(declared == c.canonical_digest(descriptor),
                detail="A retained semantic descriptor does not match its digest.")
        if checked_names is not None and name not in checked_names:
            checked_names[name] = (deepcopy(descriptor), declared)


def validate_parser(item, *, names_parser=native_names_parser_descriptor):
    """Check the installed parser against the input's reviewed description."""
    envelope = item["envelope"]
    parser = item["parser"]
    if is_native_geopackage(item):
        expected_parser = native_geopackage_parser_descriptor(envelope["product"])
    elif is_native_names(item):
        header_digest = parser.get("header_sha256")
        c.digest(header_digest)
        expected_parser = names_parser(header_digest)
    elif is_native_ons(item):
        expected_parser = native_ons_parser_descriptor(envelope["product"])
    elif is_native_lids(item):
        expected_parser = native_lids_parser_descriptor(envelope["product"], parser.get("versions_sha256"))
    else:
        expected_parser = (fixture_parser_descriptor(envelope["product"])
                           if isinstance(parser, dict) and parser.get("schema") == "v4.fixture-parser/1" else parser_descriptor())
    require(parser == expected_parser, detail="Unsupported or changed parser descriptor.")


def validate_input(item, *, resolved, names_parser=native_names_parser_descriptor, checked_names=None):
    c.fields(item, WRAPPER_FIELDS if resolved else WRAPPER_FIELDS.replace("input_id ", ""))
    c.text(item["role"]); c.text(item["grant_id"])
    envelope = deepcopy(item["envelope"])
    require(isinstance(envelope, dict))
    c.fields(envelope, "schema " + FIELDS["input"])
    c.text(envelope["product"]); c.text(envelope["role"])
    require(envelope["product"] in rights.PRODUCTS, detail="Unknown or unsupported input product/role.")
    require(item["role"] == envelope["product"] + "." + envelope["role"], detail="The global input role must bind product and native member role.")
    c.fields(item["acquisition"], "path retrieved_utc origin expected_header" + (" versions_path" if is_native_lids(item) else " header_path" if is_native_names(item) else ""))
    acquisition = item["acquisition"]
    c.relative_member(acquisition["path"]); c.instant(acquisition["retrieved_utc"])
    if is_native_geopackage(item):
        from .adapters.native_geopackage import COLUMNS, expected_member, expected_release
        product = envelope["product"]
        member, layer = expected_member(product)
        publication = expected_release(product)["publication_month"]
        require((envelope["member"], envelope["layer"]) == (member, layer), "source_roster_mismatch",
                "The GeoPackage member or selected feature layer is unsupported.", "Select the audited member and layer.")
        require(acquisition["expected_header"] == [name for name, _ in COLUMNS[layer]]
                and envelope["crs"] == "EPSG:27700", "crs_mismatch",
                "Native GeoPackage requires its exact columns and EPSG:27700.", "Preserve the audited source schema and CRS.")
        require(envelope["source_release"] == publication and envelope["coverage"] == {
                    "start": None, "end": None, "source_epoch": publication + "-01"},
                "temporal_alignment_unsupported", "Native GeoPackage requires its exact publication metadata.",
                "Preserve publication and underlying source vintages separately.")
        require(item["mapping"] == native_geopackage_mapping(product) and item["selection"] == {
                    "schema": "v4.selection/1", "fields": sorted(acquisition["expected_header"]), "partitions": [], "languages": []},
                "unsupported_adapter", "Native GeoPackage requires the full audited mapping and selection.",
                "Select every native column using the lossless SQLite cell mapping.")
    if is_native_lids(item):
        from .adapters.native_lids import HEADER
        c.relative_member(acquisition["versions_path"])
        require(acquisition["path"] != acquisition["versions_path"], detail="CSV and versions must be distinct members.")
        require(acquisition["expected_header"] == list(HEADER) and envelope["crs"] is None,
                detail="Native LIDS requires the audited header and no spatial CRS.")
    if is_native_names(item):
        from .adapters.native_names import HEADER, MEMBER_SET
        c.relative_member(acquisition["header_path"])
        require(acquisition["header_path"].endswith("/Doc/OS_Open_Names_Header.csv"),
                detail="Open Names requires the original shared header member name.")
        require(envelope["product"] == "os_open_names" and acquisition["expected_header"] == list(HEADER)
                and envelope["crs"] == "EPSG:27700", detail="Open Names requires its audited header and coordinate CRS.")
        require(isinstance(envelope["member"], str) and envelope["member"] in MEMBER_SET,
                "source_roster_mismatch", "An Open Names tile is not in the audited roster.",
                "Declare every original tile once.")
        require(envelope["source_release"] == "2026-10" and envelope["coverage"] == {
                    "start": None, "end": None, "source_epoch": "2026-10-01"}, "temporal_alignment_unsupported",
                "Open Names requires the exact October publication vintage.", "Preserve the audited release metadata.")
    if is_native_ons(item):
        from .adapters.native_ons import ONSPD_HEADER, NSUL_HEADER, ONSPD_MEMBERS, NSUL_MEMBERS, expected_release
        product = envelope["product"]
        release = expected_release(product)
        header, members, crs = ((ONSPD_HEADER, ONSPD_MEMBERS, "EPSG:27700") if product == "onspd"
                                else (NSUL_HEADER, NSUL_MEMBERS, None))
        require(acquisition["expected_header"] == list(header) and envelope["crs"] == crs,
                detail="Native ONS requires its audited header and explicit consumed-coordinate CRS.")
        require(envelope["member"] in members, "source_roster_mismatch",
                "The ONS member is not an audited permitted data member.", "Use the declared native member names.")
        require(envelope["source_release"] == release["publication_month"] and envelope["coverage"] == {
                    "start": None, "end": None, "source_epoch": release["publication_month"] + "-01"},
                "temporal_alignment_unsupported", "Native ONS requires its exact publication metadata.",
                "Preserve publication and underlying source vintages separately.")
    c.text(acquisition["origin"])
    try:
        origin = urlsplit(acquisition["origin"])
        require(origin.scheme in ("https", "fixture", "local") and bool(origin.netloc) and not origin.username and not origin.password and not origin.query and not origin.fragment,
                detail="Origin references must be credential-free acquisition metadata.")
    except ValueError:
        raise V4Error("schema_mismatch", "Invalid origin reference.", "Use a credential-free origin reference.") from None
    require(isinstance(acquisition["expected_header"], list) and bool(acquisition["expected_header"]))
    header = acquisition["expected_header"]
    for field in header:
        c.text(field)
    require(len(header) == len(set(header)))
    c.fields(item["selection"], "schema fields partitions languages")
    require(item["selection"]["schema"] == "v4.selection/1")
    for field in ("fields", "partitions", "languages"):
        text_set(item["selection"][field])
    require(bool(item["selection"]["fields"]) and set(item["selection"]["fields"]) <= set(header))
    validate_parser(item, names_parser=names_parser)
    c.fields(item["mapping"], "schema columns")
    require(item["mapping"]["schema"] == "v4.mapping/1" and isinstance(item["mapping"]["columns"], list) and bool(item["mapping"]["columns"]))
    sources, targets = [], []
    for column in item["mapping"]["columns"]:
        c.fields(column, "source target type nullable")
        c.text(column["source"]); c.text(column["target"])
        supported_types = ("sqlite_cell",) if is_native_geopackage(item) else ("text", "int64", "boolean")
        require(column["type"] in supported_types and type(column["nullable"]) is bool)
        sources.append(column["source"]); targets.append(column["target"])
    require(set(sources) == set(item["selection"]["fields"]) and len(sources) == len(set(sources)) and len(targets) == len(set(targets)))
    c.ordered(item["mapping"]["columns"], lambda column: column["target"].encode())
    _check_descriptor_digests(item, checked_names if is_native_names(item) else None)
    if is_native_geopackage(item):
        require(envelope["format"] == "gpkg" and envelope["encoding"] is None,
                detail="Native GeoPackage requires its binary format and null text encoding.")
    else:
        require(envelope["format"] == "csv" and envelope["encoding"] == "utf-8" and envelope["layer"] is None,
                detail="This parser requires a declared UTF-8 CSV member without a feature layer.")
    require(envelope["crs"] is None or envelope["crs"] in ("EPSG:27700", "EPSG:4326"),
            "crs_mismatch", "The source declares an unsupported CRS.", "Use a reviewed supported CRS declaration; never infer coordinates.")
    if not resolved:
        for name, replacement in (("bytes", 0), ("records", 0), ("member_sha256", "0" * 64)):
            if envelope[name] is None:
                envelope[name] = replacement
    validate_envelope(envelope)
    if resolved:
        c.digest(item["input_id"])
        require(item["input_id"] == identity_digest(envelope), detail="Input identity does not match its envelope.")


def check_roster(root, namespace, inputs, *, watch=None):
    c.relative_member(namespace)
    root = root.resolve()
    paths = [path for item in inputs for path in
             ([item["acquisition"]["path"], item["acquisition"]["versions_path"]] if is_native_lids(item)
              else [item["acquisition"]["path"]])]
    expected = set(paths)
    require(len(expected) == len(paths), "duplicate_file_identity", "Multiple input roles reference the same storage member.", "Bind each native member once.")
    shared_headers = {item["acquisition"]["header_path"] for item in inputs if is_native_names(item)}
    require(len(shared_headers) <= 1 and not (shared_headers & expected), "duplicate_file_identity",
            "Open Names requires one shared header distinct from all data and other metadata members.",
            "Reference the same original header member from every native tile.")
    expected |= shared_headers
    require(all(path.startswith(namespace + "/") for path in expected), "unsafe_path",
            "Every acquisition path must be inside the declared input directory.", "Separate source members from control and output documents.")
    try:
        actual = _roster_members(root, namespace, watch)
    except _ObserverDescriptorLimit:
        # Release the observer and the incomplete inventory before starting over.
        watch.disable()
        actual = None
    if actual is None:
        # If enrolment broke mid-walk, a notification for an earlier folder
        # may have been lost. Check every member once more without a watcher.
        actual = _roster_members(root, namespace, None)
    require(expected <= actual, "required_part_missing", "A required member is missing from the pinned roster.", "Restore all declared members.")
    require(actual <= expected, "unexpected_part", "An undeclared member exists in the input directory.", "Pin the exact source roster or isolate unrelated files.")


class _ObserverDescriptorLimit(Exception):
    """The folder observer may have taken the last free file descriptor."""


def _roster_members(root, namespace, watch):
    # The starting folder can be replaced while we release the observer.
    # Check its current target before enrolling or listing on either attempt.
    directory = (root / namespace).resolve()
    require(directory.is_relative_to(root), "unsafe_path", "The input directory escapes the data root.", "Use a local input directory.")
    require(directory.is_dir(), "required_part_missing", "The declared input directory is unavailable.", "Restore the complete pinned member roster.")

    # A partial listing could hide an undeclared file. Refuse it even if
    # every expected file has already been found.
    def unreadable_directory(error):
        if error.errno == errno.EMFILE and watch is not None and watch.active:
            raise _ObserverDescriptorLimit from None
        raise V4Error("required_part_missing", "The complete input directory cannot be read.",
                      "Restore access to every folder in the pinned roster.") from None

    actual = set()
    physical = set()
    if watch is not None:
        watch.watch(root / namespace)
        if not watch.active:
            watch = None  # No listing has started, so one full walk suffices.
    for folder, directories, filenames in os.walk(root / namespace, onerror=unreadable_directory):
        folder = Path(folder)
        # Stable order makes the first reported error reproducible.
        directories.sort()
        filenames.sort()
        if any((folder / name).is_symlink() for name in directories):
            raise V4Error("unsafe_path", "Directory symlinks are forbidden in the source roster.", "Use explicit native member paths.")
        if watch is not None:
            for name in directories:
                watch.watch(folder / name)
                if not watch.active:
                    return None
        for name in filenames:
            path = folder / name
            relative = path.relative_to(root).as_posix()
            resolved, metadata = _resolve_file(root, relative)
            if watch is not None and resolved != path:
                # A symlink target could change outside the monitored tree.
                watch.disable()
                return None
            identity = (metadata.st_dev, metadata.st_ino)
            require(identity not in physical, "duplicate_file_identity", "Two member paths resolve to one physical file.", "Bind each physical member once.")
            physical.add(identity)
            actual.add(relative)
    return actual


def audit_member(root, item, *, connection=None):
    path = safe_path(root, item["acquisition"]["path"])
    if is_native_geopackage(item):
        from .native_geopackage_intake import read_member
        actual = {}
        for _record in read_member(root, item, connection=connection, receipt=actual):
            pass
    elif is_native_names(item) or is_native_ons(item) or is_native_lids(item):
        if is_native_names(item):
            from .native_names_intake import read_member
        elif is_native_ons(item):
            from .native_ons_intake import read_member
        else:
            from .native_lids_intake import read_member
        actual = {}
        for _record in read_member(root, item, receipt=actual):
            pass
    else:
        actual = csv_parser.audit(path, item["acquisition"]["expected_header"])
    for name, value in actual.items():
        require(item["envelope"][name] is None or item["envelope"][name] == value,
                "input_digest_mismatch", "Member bytes, count or checksum differ from the declaration.", "Restore the declared source; do not replace a declared digest on mismatch.")
    # Only resolution fills missing observations. Execution and reuse audit
    # the original bytes against an already complete, read-only declaration.
    if "input_id" not in item:
        item["envelope"].update(actual)
        item["input_id"] = identity_digest(item["envelope"])


def validate_shared(value, *, environment, resolved, check_rights=True):
    require(environment in ("lab", "production"), "target_scope_forbidden", "Unknown target environment.", "Select an explicit configured environment.", 3)
    require(value["profile"] in ("fixture", "gb_open", "v3_control"))
    c.day(value["as_of"]); c.relative_member(value["input_directory"])
    rights.validate_scope(value["scope"]); rights.validate_policy(value["policy"])
    require(value["profile"] != "fixture" or value["scope"]["kind"] == "fixture")
    validate_config(value["config"]); validate_transforms(value["transforms"], value["config"])
    require(isinstance(value["inputs"], list) and bool(value["inputs"]) and isinstance(value["grants"], list))
    grants = {}
    for grant in value["grants"]:
        rights.validate_grant(grant)
        require(grant["id"] not in grants, detail="Duplicate grant identifier.")
        grants[grant["id"]] = grant
    roles, identities = set(), set()
    grant_inputs = {identifier: [] for identifier in grants}

    # Only the header digest depends on the input. Read the two modules and
    # two contracts once, even if a malformed roster alternates header digests.
    expected_names = None

    def names_parser(header_digest):
        nonlocal expected_names
        if expected_names is None:
            expected_names = native_names_parser_descriptor(header_digest)
        return {**expected_names, "header_sha256": header_digest}

    checked_names = {}
    for item in value["inputs"]:
        validate_input(item, resolved=resolved, names_parser=names_parser, checked_names=checked_names)
        role = item["role"]
        require(role not in roles, "duplicate_file_identity", "A globally unique input role occurs twice.", "Bind each role once.")
        roles.add(role)
        envelope = item["envelope"]
        identity = tuple(envelope[key] for key in ("publisher", "product", "source_release", "role", "member", "layer"))
        require(identity not in identities, "duplicate_file_identity", "A native member identity occurs twice.", "Bind each member once.")
        identities.add(identity)
        require(envelope["product"] in value["policy"]["products"], "grant_denied", "The effective policy does not enable this product.", "Remove the input or review a new policy revision.", 3)
        require(item["grant_id"] in grants, "grant_review_required", "An influencing input lacks a reviewed grant.", "Supply its complete reviewed grant revision.", 3)
        if is_native_geopackage(item):
            grant = grants[item["grant_id"]]
            require(environment == "lab" and value["profile"] == "fixture" and value["scope"]["kind"] == "fixture"
                    and envelope["publisher"] == "fixture" and grant["fixture_only"], "target_scope_forbidden",
                    "Native GeoPackage intake currently requires invented fixtures and lab authority.",
                    "Use invented native-format fixtures; national source execution is not enabled.", 3)
            require({"GB-ENG", "GB-SCT", "GB-WLS"} <= set(grant["territories"]), "grant_scope_mismatch",
                    "Native GeoPackage rows lack country evidence and require full GB source permission.",
                    "Review a grant covering the complete supported GB delivery; do not infer country from geometry.", 3)
        grant_inputs[item["grant_id"]].append(item)
    if check_rights:
        for identifier, inputs in grant_inputs.items():
            rights.evaluate_inputs(grants[identifier], inputs, profile=value["profile"],
                                   environment=environment, scope=value["scope"])
    names = [item for item in value["inputs"] if item["envelope"]["product"] == "os_open_names"]
    native_names = [item for item in names if is_native_names(item)]
    if native_names:
        from .adapters.native_names import validate_members
        require(len(native_names) == len(names), "source_roster_mismatch",
                "Native and synthetic Open Names schemas cannot be mixed.", "Declare the complete audited native roster.")
        validate_members([item["envelope"]["member"] for item in native_names])
        require(len({(item["acquisition"]["header_path"], item["parser"]["header_sha256"]) for item in native_names}) == 1,
                "source_roster_mismatch", "Every Open Names tile must reference the same original header bytes.",
                "Bind one shared header path and digest across the complete tile roster.")
    for product in ("onspd", "nsul"):
        selected = [item for item in value["inputs"] if item["envelope"]["product"] == product]
        native = [item for item in selected if is_native_ons(item)]
        if native:
            require(len(native) == len(selected), "source_roster_mismatch",
                    "Native and synthetic ONS schemas cannot be mixed for one product.", "Declare one audited native roster.")
            members = [item["envelope"]["member"] for item in native]
            if product == "nsul":
                from .adapters.native_ons import validate_nsul_members
                validate_nsul_members(members)
            else:
                require(len(members) == len(set(members)), "source_roster_mismatch",
                        "An ONSPD area member is declared more than once.", "Bind each selected original area member once.")
    for product in ("os_open_usrn", "os_open_roads"):
        selected = [item for item in value["inputs"] if item["envelope"]["product"] == product]
        if any(is_native_geopackage(item) for item in selected):
            require(len(selected) == 1, "source_roster_mismatch",
                    "A native GeoPackage product requires exactly its single audited member and layer.",
                    "Do not mix or duplicate native and synthetic spatial deliveries.")
    require(set(grants) == {item["grant_id"] for item in value["inputs"]}, detail="Unused grant declarations are not part of a resolved input lock.")
    if value["profile"] == "gb_open":
        require({item["envelope"]["product"] for item in value["inputs"]} == set(rights.PRODUCTS),
                "required_part_missing", "The base profile is missing a required product role.", "Provide the complete approved base input roster.")
    return grants


def validate_current_grants(value, *, environment, records):
    if records is None:
        return
    require(isinstance(records, dict))
    grants = {grant["id"]: grant for grant in value["grants"]}
    grant_inputs = {}
    for item in value["inputs"]:
        grant_inputs.setdefault(item["grant_id"], []).append(item)
    for identifier, inputs in grant_inputs.items():
        require(identifier in records, "grant_review_required", "A referenced grant has no current registry revision.", "Register an authoritative reviewed grant revision before admission.", 3)
        current = records[identifier]
        rights.evaluate_inputs(current, inputs, profile=value["profile"], environment=environment, scope=value["scope"])
        require(current["id"] == identifier)
        require(current == grants[identifier], "grant_revision_changed", "The authoritative current grant differs from the locked revision.",
                "Review the changed grant and resolve a new immutable lock; never silently rewrite the old lock.", 3)


def semantic_lock(value):
    grant_digests = {grant["id"]: c.canonical_digest(grant) for grant in value["grants"]}
    envelope = {"schema": "v4.lock/1", "profile": value["profile"], "as_of": value["as_of"],
                "scope_digest": c.canonical_digest(value["scope"]), "policy_digest": c.canonical_digest(value["policy"]),
                "inputs": sorted(({"role": item["role"], "input_id": item["input_id"],
                                   "grant_digest": grant_digests[item["grant_id"]]} for item in value["inputs"]), key=lambda item: item["role"].encode()),
                "config_digest": c.canonical_digest(value["config"])}
    validate_envelope(envelope)
    return envelope
