"""Isolated V4 lab commands; later release lifecycle remains unsupported."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import unicodedata
import uuid

from .errors import V4Error


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse's message can echo sensitive unrecognised argument values.
        raise V4Error('arguments_invalid', 'Invalid or missing V4 command arguments.', 'Use pipeline v4 --help or command --help.', exit_code=2)


def parser() -> Parser:
    p = Parser(prog='pipeline v4', description='Isolated V4 lab execution. Release activation remains unsupported.')
    commands = p.add_subparsers(dest='command', required=True, parser_class=Parser)
    for name in ('doctor', 'migrate', 'lock', 'plan', 'ingest', 'build', 'inspect'):
        command = commands.add_parser(name)
        command.add_argument('--environment', default=os.environ.get('POSTCODES_V4_ENV'), help='Explicit lab environment (or POSTCODES_V4_ENV)')
        command.add_argument('--root', type=Path, default=os.environ.get('POSTCODES_V4_ROOT'), help='Explicit data root (or POSTCODES_V4_ROOT)')
        if name == 'migrate':
            command.add_argument('--checkout', required=True, help='Full reviewed source Git revision')
            command.add_argument('--lock-timeout-ms', type=int, default=5000, help='Migration lock timeout, 1..60000 ms')
        elif name == 'lock':
            command.add_argument('--spec', type=Path, required=True)
            command.add_argument('--out', type=Path, required=True)
        elif name in ('ingest','build','inspect'):
            command.add_argument('--lock',type=Path,required=True)
            if name=='inspect':
                command.add_argument('--run-id',required=True)
            else:
                command.add_argument('--engine',choices=('postgres',),default='postgres')
                command.add_argument('--checkout',required=True,help='Full reviewed source Git revision')
                command.add_argument('--actor',help='Operational actor; defaults to authenticated database role')
                command.add_argument('--workers',type=int,choices=(1,2),default=1)
                mode=command.add_mutually_exclusive_group()
                mode.add_argument('--resume',help='Prior run for this exact lock and engine')
                mode.add_argument('--rebuild',action='store_true',help='Recompute privately and compare immutable node hashes')
        elif name == 'plan':
            command.add_argument('--lock', type=Path, required=True)
            command.add_argument('--engine', choices=('postgres',), default='postgres')
    for name in ('verify','coverage','diff','explain','publish','rollback','status'):
        commands.add_parser(name, help='Not implemented in M2')
    return p


def main(argv=None, *, dsn=None) -> int:
    run_id = str(uuid.uuid4())
    command = None
    audit_path = None
    envelope = {'schema':'v4.command/1','command':None,'status':'error','run_id':run_id,'release_id':None,'report_path':None}
    try:
        actual = list(sys.argv[1:] if argv is None else argv)
        unsupported = ('verify','coverage','diff','explain','publish','rollback','status')
        if actual and actual[0] in unsupported:
            envelope['command'] = actual[0]
            raise V4Error('command_unsupported', 'This V4 lifecycle command is not implemented in M2.', 'Use doctor, migrate, lock, plan, ingest, build or inspect.', exit_code=2)
        args = parser().parse_args(actual)
        command = args.command
        envelope['command'] = command
        if command not in ('doctor','migrate','lock','plan','ingest','build','inspect'):
            raise V4Error('command_unsupported', 'This V4 lifecycle command is not implemented in M2.', 'Use doctor, migrate, lock, plan, ingest, build or inspect; consult the delivery plan for later milestones.', exit_code=2)
        if unicodedata.unidata_version != '17.0.0':
            raise V4Error('unicode_runtime_unsupported', 'V4 requires Unicode 17.0.0.', 'Install the isolated supported V4 runtime.', exit_code=2)
        if not args.environment or args.root is None:
            raise V4Error('target_configuration_missing','Explicit environment and data root are required.','Set --environment/--root or POSTCODES_V4_ENV/POSTCODES_V4_ROOT.',exit_code=3)
        if args.environment != 'lab':
            raise V4Error('target_environment_unsupported','M2 supports lab operations only.','Select the dedicated lab environment.',exit_code=3)
        root = Path(args.root)
        if not root.is_absolute() or not root.is_dir() or root.resolve() != root or root.stat().st_mode & 0o022 or root.stat().st_uid != os.getuid():
            raise V4Error('target_root_unsafe','The data root must be an existing absolute directory without symlinks.','Select a dedicated lab data root.',exit_code=3)
        # Prepare the private audit destination before doing operational work.
        audit_root = root / 'runs'
        if audit_root.is_symlink() or (audit_root.exists() and (not audit_root.is_dir() or audit_root.stat().st_mode & 0o022 or audit_root.stat().st_uid != os.getuid())):
            raise V4Error('audit_path_unsafe','The audit directory must not be a symlink.','Provision a private runs directory.',exit_code=3)
        audit_root.mkdir(mode=0o700,exist_ok=True)
        audit_dir = audit_root / run_id
        audit_dir.mkdir(mode=0o700)
        audit_path = audit_dir / 'command.json'
        envelope['report_path'] = f'runs/{run_id}/command.json'
        if command in ('doctor','migrate'):
            from .registry import target
            from .migrations import doctor, migrate
            selected = target(args.environment,root)
            explicit_dsn = dsn if dsn is not None else os.environ.get('PIPELINE_DSN')
            if command == 'doctor':
                result = doctor(explicit_dsn,selected)
            else:
                result = migrate(explicit_dsn,selected,checkout=args.checkout,lock_timeout_ms=args.lock_timeout_ms)
        elif command in ('ingest','build','inspect'):
            from .registry import target
            from .executor import run_lock,inspect_run
            selected=target(args.environment,root)
            explicit_dsn=dsn if dsn is not None else os.environ.get('PIPELINE_DSN')
            if command=='inspect':
                result=inspect_run(explicit_dsn,selected,args.lock,args.run_id)
            else:
                result=run_lock(explicit_dsn,selected,args.lock,checkout=args.checkout,actor=args.actor,workers=args.workers,
                                resume=args.resume,rebuild=args.rebuild,through='I' if command=='ingest' else 'L',run_id=run_id)
        else:
            from . import service
            if command == 'lock':
                from . import manifest
                request = manifest.read_document(args.spec)
                # Only the spatial source path needs a database for decoding.
                # The service still validates the request before source access.
                inputs = request.get('inputs', []) if isinstance(request, dict) else []
                spatial = isinstance(inputs, list) and any(manifest.is_native_geopackage(item) for item in inputs if isinstance(item, dict))
                if spatial:
                    from .registry import target
                    from .store import PostgresStore
                    explicit_dsn = dsn if dsn is not None else os.environ.get('PIPELINE_DSN')
                    with PostgresStore(explicit_dsn, target(args.environment, root)).connect() as conn:
                        lock = service.resolve_lock(args.spec,environment=args.environment,root=root,connection=conn)
                else:
                    lock = service.resolve_lock(args.spec,environment=args.environment,root=root)
                service.write_lock(lock,args.out)
                result = {'lock_digest':lock['lock_digest'],'output_written':True,'current_grant_state':lock.get('current_grant_state','pending')}
            else:
                explicit_dsn = dsn if dsn is not None else os.environ.get('PIPELINE_DSN')
                records = None
                grants = None
                if explicit_dsn:
                    from .registry import planning_records, target
                    records,grants = planning_records(explicit_dsn,target(args.environment,root),
                        authorize=lambda current: service.plan_lock(args.lock,environment=args.environment,root=root,engine=args.engine,grant_records=current))
                result = service.plan_lock(args.lock,environment=args.environment,root=root,engine=args.engine,cache_records=records,grant_records=grants)
        envelope.update(status='ok',result=result,release_id=result.get('release_id'))
        code = 0
    except V4Error as exc:
        envelope.update(error={'code':exc.code,'detail':exc.detail,'recovery':exc.recovery})
        code = exc.exit_code
    except (OSError,ValueError,ImportError):
        envelope.update(error={'code':'storage_or_dependency_failure','detail':'The local operation failed.','recovery':'Check the isolated installation and private file permissions.'})
        code = 5
    except Exception:
        envelope.update(error={'code':'command_failed','detail':'The command could not complete safely.','recovery':'Check the installed package compatibility and private diagnostics.'})
        code=5
    if audit_path is not None:
        # Deliberately exclude result, DSN, file content, SQL and error detail.
        audit = {k:envelope[k] for k in ('schema','command','status','run_id','release_id')}
        audit['error_code'] = envelope.get('error',{}).get('code')
        try:
            fd = os.open(audit_path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
            with os.fdopen(fd,'w',encoding='utf-8') as stream:
                json.dump(audit,stream,sort_keys=True,separators=(',',':'))
                stream.flush()
                os.fsync(stream.fileno())
        except OSError:
            envelope.update(status='error',error={'code':'audit_write_failed','detail':'The private command receipt could not be written.','recovery':'Restore audit storage before retrying.'})
            code=5
    print(json.dumps(envelope,ensure_ascii=False,sort_keys=True,separators=(',',':')))
    return code
