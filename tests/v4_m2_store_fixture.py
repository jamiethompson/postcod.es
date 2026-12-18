"""Private PostgreSQL fixture helpers; no existing database or live grant input."""
import uuid
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.types.json import Jsonb
import psycopg
import harness
from pipeline.v4 import canonical as c, registry
from pipeline.v4.migrations import migrate


def database(lab,root):
    name='m2_'+uuid.uuid4().hex[:20]
    with psycopg.connect(lab['dsn'],autocommit=True) as conn:
        conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    dsn=make_conninfo(**{**conninfo_to_dict(lab['dsn']),'dbname':name})
    with psycopg.connect(dsn,autocommit=True) as conn: conn.execute('CREATE EXTENSION postgis')
    harness.designate(root,lab,name)
    selected=registry.target('lab',root)
    migrate(dsn,selected,checkout='cde17b34c56a0030e59dde75d980997c0da4e209')
    return dsn,selected


def register_grants(conn,lock):
    for record in lock['grants']:
        digest=c.canonical_digest(record)
        conn.execute('''INSERT INTO v4_meta.grant_record(grant_id,revision,scope,purposes,territories,effective_from,effective_to,decision,terms_digest,reviewer,record,grant_digest)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
            (record['id'],record['revision'],Jsonb(registry.grant_scope(record)),Jsonb(record['purposes']),record['territories'],record['valid_from'],record['valid_until'],record['decision'],record['terms_sha256'],record['reviewer'],Jsonb(record),digest))
        conn.execute('''INSERT INTO v4_meta.grant_current VALUES(%s,%s,%s) ON CONFLICT(grant_id)
            DO UPDATE SET revision=EXCLUDED.revision,grant_digest=EXCLUDED.grant_digest''',(record['id'],record['revision'],digest))
