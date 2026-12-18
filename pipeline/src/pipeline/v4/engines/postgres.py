"""One PostgreSQL materialization path, with executor-owned transactions."""
import re
from psycopg import sql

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


def engine_fingerprint(conn):
    """Exact tested engine settings bound by executable transform descriptors."""
    ext_schema=conn.execute("SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='postgis'").fetchone()
    require(ext_schema is not None,'prerequisite_unsupported','PostGIS must be installed.','Install the supported lab extension.')
    postgis=conn.execute(sql.SQL('SELECT {}.postgis_full_version()').format(sql.Identifier(ext_schema[0]))).fetchone()[0]
    postgis=normalize_postgis_version(postgis)
    settings=conn.execute("SELECT current_setting('server_version_num')::int,current_setting('server_encoding'),datcollate,datctype FROM pg_catalog.pg_database WHERE datname=current_database()").fetchone()
    return {'postgres_version_num':settings[0],'postgis_full_version':postgis,'server_encoding':settings[1],
            'lc_collate':settings[2],'lc_ctype':settings[3]}


def normalize_postgis_version(value):
    # These two PROJ fields describe local installation/cache locations, not
    # transform semantics. Preserve all versions, feature flags and endpoints.
    return re.sub(r'\s+(?:USER_WRITABLE_DIRECTORY|DATABASE_PATH)=.*?(?=\s+[A-Z_]+=|"|$)','',value)


