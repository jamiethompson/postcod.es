"""Owned, socket-only PostgreSQL/PostGIS fixture; never accepts an existing DSN."""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


@contextmanager
def isolated_libpq():
    """Do not let inherited libpq environment override even an explicit socket."""
    previous={key:value for key,value in os.environ.items() if key.startswith('PG')}
    for key in previous:
        del os.environ[key]
    try:
        yield
    finally:
        for key in list(os.environ):
            if key.startswith('PG'):
                del os.environ[key]
        os.environ.update(previous)


@contextmanager
def postgres(bin_dir: Path):
    import psycopg
    from psycopg.conninfo import make_conninfo
    if not (bin_dir / 'initdb').is_file() or not (bin_dir / 'pg_ctl').is_file():
        raise RuntimeError('Select an explicit PostgreSQL 18 bin directory')
    # Short socket pathname also works under macOS Unix-socket limits.
    with isolated_libpq(), tempfile.TemporaryDirectory(prefix='v4pg-',dir='/tmp') as directory:
        lab = Path(directory).resolve()
        db = lab / 'db'
        env = {k:v for k,v in os.environ.items() if not k.startswith('PG') and not k.startswith('PIPELINE_')}
        def run(args):
            subprocess.run([str(bin_dir / args[0]),*args[1:]],env=env,check=True,capture_output=True,text=True)
        run(['initdb','-D',str(db),'-U','v4_owner','--auth=trust','--no-locale','--encoding=UTF8'])
        started = False
        try:
            started = True
            run(['pg_ctl','-D',str(db),'-l',str(lab/'server.log'),'-o',f"-c listen_addresses='' -k {lab} -p 5432",'-w','start'])
            dsn = make_conninfo(host=str(lab),port=5432,dbname='postgres',user='v4_owner')
            with psycopg.connect(dsn,autocommit=True) as conn:
                cluster = conn.execute('SELECT system_identifier::text FROM pg_control_system()').fetchone()[0]
            yield {'dsn':dsn,'cluster':cluster,'host':str(lab),'port':5432,'user':'v4_owner'}
        finally:
            if started and (db/'postmaster.pid').exists():
                run(['pg_ctl','-D',str(db),'-m','fast','-w','stop'])


def designate(root: Path, lab: dict, database: str):
    root.mkdir(exist_ok=True)
    path=root/'v4-target.json'
    path.write_text(json.dumps({'schema':'v4.target/1','environment':'lab','database':database,'user':lab['user'],
        'system_identifier':lab['cluster'],'host':lab['host'],'port':lab['port'],'allow_initialise':True}))
    path.chmod(0o600)
