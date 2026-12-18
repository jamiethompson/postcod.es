"""One PostgreSQL materialization path, with executor-owned transactions."""
from ..errors import require
from ..canonical import canonical_digest
from ..relations import relation_bundle
from .common import create_tables, insert


def materialize(conn, *, node, lock, root, tables, parents):
    stage=node["stage"]
    require(set(tables)==set(relation_bundle()["stage_outputs"][stage]),detail="The executor output roster differs from the pinned stage contract.")
    require(all(isinstance(ref,tuple) and len(ref)==2 and ref[0]=="v4_work" for ref in tables.values()),
            "unsafe_target","Engine outputs must be attempt-private work tables.","Use the executor-provided work namespace.")
    create_tables(conn,tables)
    if stage=="P":
        insert(conn,tables,"policy",[{"grant_digest":canonical_digest(grant),"decision":grant["decision"],"purposes":grant["purposes"],
            "territories":grant["territories"],"fields":grant["fields"],"roles":grant["roles"]} for grant in lock["grants"]])
        return
    if stage=="O":
        require(lock["policy"]["observations_enabled"] is False,"unsupported_policy","Optional observations are disabled.","Keep the baseline fixture profile.",3)
        return
    from . import ingest,directory,support,names,evidence,spatial,ranking,projection
    modules={"I":ingest,"D":directory,"U":support,"N":names,"E":evidence,"S":spatial,"R":ranking,"L":projection}
    modules[stage].materialize(conn,node=node,lock=lock,root=root,tables=tables,parents=parents)
