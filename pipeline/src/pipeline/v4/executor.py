"""One PostgreSQL execution path with bounded independent stage workers."""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import threading
import time
import uuid

from . import canonical as c,manifest
from .errors import V4Error,require
from .execution import run_uuid
from .folder_changes import FolderChanges
from .planner import build_plan
from .policy import check_grant_times
from .store import PostgresStore,engine_fingerprint
from . import materialization as physical


class Heartbeat:
    def __init__(self,store,claim,lease_timeout_ms):
        self.store=store; self.claim=claim; self.timeout=lease_timeout_ms
        self.stop=threading.Event(); self.error=None
        self.thread=threading.Thread(target=self.renew,daemon=True)

    def renew(self):
        while not self.stop.wait(self.timeout/3000):
            try: self.claim=self.store.heartbeat(self.claim,lease_timeout_ms=self.timeout)
            except Exception as error:
                self.error=error; return

    def __enter__(self): self.thread.start(); return self
    def __exit__(self,*unused): self.stop.set(); self.thread.join(timeout=6)


def read_lock(path):
    try: return c.loads(path.read_bytes(),sealed=True)
    except OSError:
        raise V4Error('document_unavailable','The immutable lock is unavailable.','Restore the resolved lock.') from None


def run_lock(dsn,selected,lock_path,*,checkout,actor=None,workers=1,resume=None,rebuild=False,through='L',run_id=None,
             lease_timeout_ms=30000,lease_wait_timeout_ms=5000):
    require(type(workers) is int and workers in (1,2),'workers_invalid','M2 supports one or two workers.','Select --workers 1 or 2.')
    require(not (resume and rebuild),'arguments_invalid','Resume and rebuild are mutually exclusive.','Select one execution mode.')
    require(through in ('I','L'))
    lock = read_lock(lock_path)
    store = PostgresStore(dsn, selected)
    run_id = str(uuid.uuid4()) if run_id is None else run_id
    run_uuid(run_id)
    with FolderChanges() as watch:
        with store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
            manifest.validate_execution(lock, environment=selected.environment,
                                        engine_fingerprint=fingerprint, through=through)
            lock = store.prepare_run(conn, lock, watch)
            # Even a wholly cached run must hash every original member.
            for item in lock['inputs']:
                manifest.audit_member(selected.root, item, connection=conn)
            if resume:
                run_uuid(resume)
                previous = conn.execute(
                    'SELECT lock_hash,engine_fingerprint FROM v4_meta.run WHERE run_id=%s',
                    (resume,)).fetchone()
                require(previous == (lock['lock_digest'], fingerprint), 'resume_plan_mismatch',
                        'The prior attempt does not match this lock and engine.',
                        'Resume only the exact reviewed plan.')
            store.register_run(conn, lock, run_id=run_id, checkout=checkout,
                               actor=actor or selected.designation['user'])
            if resume:
                conn.execute('UPDATE v4_meta.run SET resumed_from=%s WHERE run_id=%s', (resume, run_id))
            plan = build_plan(lock, environment=selected.environment, grants_current=True)

        # Registration must commit before a worker can acquire its own lease.
        return _execute_plan(store, lock, plan, run_id, through=through, workers=workers,
                             rebuild=rebuild, resume=resume, lease_timeout_ms=lease_timeout_ms,
                             lease_wait_timeout_ms=lease_wait_timeout_ms)


def _execute_plan(store, lock, plan, run_id, *, through, workers, rebuild, resume,
                  lease_timeout_ms, lease_wait_timeout_ms):
    selected = store.selected
    nodes=[node for node in plan['nodes'] if through=='L' or node['stage'] in ('P','I')]
    nodes_by_key = {node["node_key"]: node for node in nodes}
    futures={}

    def execute(node,dependencies):
        parents={role:future.result() for role,future in dependencies.items()}
        if not rebuild and node['stage']!='P':
            result = store.reuse_if_verified(run_id, node, lock)
            if result is not None:
                return result
        deadline=time.monotonic()+lease_wait_timeout_ms/1000
        while True:
            try:
                claim=store.acquire(run_id,node,owner=run_id,lease_timeout_ms=lease_timeout_ms,decision='recheck' if node['stage']=='P' else 'miss')
                break
            except V4Error as error:
                if error.code!='lease_conflict' or time.monotonic()>=deadline: raise
                time.sleep(.02)
        try:
            with Heartbeat(store,claim,lease_timeout_ms) as heartbeat:
                with store.connect() as conn:
                    store.authorize(conn,lock)
                    checked={}
                    visited = {}
                    for role, parent in parents.items():
                        parent_node = nodes_by_key[parent['node_key']]
                        checked[role] = store.verified(conn, parent_node, lock, visited)
                        require(checked[role] is not None,'cache_integrity_mismatch','A parent lost admitted materialization.','Inspect or explicitly rebuild the dependency.',4)
                    tables=store.private_tables(claim,node['stage'])
                    for table in tables.values():
                        from psycopg import sql
                        existing=conn.execute('SELECT to_regclass(%s)',(sql.Identifier(*table).as_string(conn),)).fetchone()[0]
                        require(existing is None,'physical_name_collision','An attempt-private table name is already occupied.','Preserve the conflicting object and create a fresh attempt.',4)
                    from .engines.postgres import materialize
                    materialize(conn,node=node,lock=lock,root=selected.root,tables=tables,
                                parents={role:{name:(row['table_schema'],row['table_name']) for name,row in parent['outputs'].items()} for role,parent in checked.items()})
                    if heartbeat.error: raise heartbeat.error
                    result=store.commit_materialization(conn,node,claim,tables,lock)
                    if result['decision'] != 'determinism_incident':
                        store.record_run_node(conn, run_id, result)
                        check_grant_times(lock['grants'])
            if result['decision']=='determinism_incident':
                raise V4Error('determinism_incident','The same node identity produced different semantic or lineage content.','Preserve both materialization receipts and investigate the earliest differing ancestor.',4)
            return result
        except Exception as error:
            store.fail_attempt(claim,error.code if isinstance(error,V4Error) else 'engine_failure')
            raise

    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            active = set()
            for node in nodes:
                # A permission refusal or invalid shared directory affects
                # every job. A damaged file can still leave independent work
                # worth completing for a resume.
                if len(active) == workers:
                    completed, active = wait(active, return_when=FIRST_COMPLETED)
                    errors = (job.exception() for job in completed)
                    if any(isinstance(error, V4Error) and error.stops_run for error in errors):
                        break
                dependencies = {
                    item["role"]: futures[item["role"]]
                    for item in node["envelope"]["dependencies"] if item["kind"] == "node"
                }
                job = pool.submit(execute, node, dependencies)
                futures[node["role"]] = job
                active.add(job)
            # Keep the original exception and plan order. Leaving the pool
            # waits for active transactions to commit or release their leases.
            results = [job.result() for job in futures.values()]
        candidate={}
        if through=='L':
            from .candidate import candidate_identity
            with store.connect() as conn:
                store.authorize(conn,lock)
                # Re-read every admission while retaining table/grant locks for
                # the candidate claim; worker results alone are not authority.
                verified=[]
                # A diamond can reach the same immutable replica many times.
                # Only share verified handles inside this transaction, while
                # the grant, admission and output locks remain held.
                visited = {}
                for node,previous in zip(nodes,results):
                    checked=store.verified(conn,node,lock,visited,materialization_id=previous['materialization_id'])
                    require(checked is not None,'cache_integrity_mismatch','A completed output lost admission.','Rebuild the complete candidate explicitly.',4)
                    checked['decision']=previous['decision']
                    verified.append(checked)
                results=verified
                store.authorize(conn, lock)
                candidate=candidate_identity(conn,lock,{'published':False,'nodes':results})
                conn.execute('UPDATE v4_meta.run SET candidate_release_id=%s WHERE run_id=%s',(candidate['release_id'],run_id))
                check_grant_times(lock['grants'])
        store.finish_run(run_id)
    except Exception as error:
        store.finish_run(run_id,error_code=error.code if isinstance(error,V4Error) else 'engine_failure')
        raise
    return {'schema':'v4.ingest/1' if through=='I' else 'v4.build/1','status':'complete','run_id':run_id,'lock_digest':lock['lock_digest'],
            'published':False,'resumed_from':resume,'nodes':results,**candidate,
            'outputs':results[-1]['outputs'] if through=='L' else {row['role']:row['outputs'] for row in results if row['stage']=='I'}}


def inspect_run(dsn,selected,lock_path,run_id):
    run_uuid(run_id)
    lock=read_lock(lock_path)
    store=PostgresStore(dsn,selected)
    with FolderChanges() as watch, store.connect() as conn:
        lock = store.prepare_run(conn, lock, watch)
        run=conn.execute('SELECT state,lock_hash,resumed_from,candidate_release_id FROM v4_meta.run WHERE run_id=%s',(run_id,)).fetchone()
        require(run is not None and run[1]==lock['lock_digest'],'run_not_found','The run is missing or belongs to a different lock.','Select an authorized run for the supplied immutable lock.')
        rows=conn.execute('''SELECT DISTINCT ON (e.node_role) e.node_role,e.node_key,e.decision,n.manifest,e.materialization_id
            FROM v4_meta.run_node e JOIN v4_meta.node n USING(node_key) WHERE e.run_id=%s
            ORDER BY e.node_role,e.event_id DESC''',(run_id,)).fetchall()
        # Several run outputs can share an ancestor. Reuse its verification
        # only while this transaction holds the grant and table locks.
        verified_copies = {}
        results = []
        for role, key, decision, envelope, receipt in rows:
            node = {"role": role, "node_key": key, "stage": envelope["stage"], "envelope": envelope}
            result = store.verified(
                conn, node, lock, verified_copies, materialization_id=receipt, historical=True
            )
            require(result is not None, "cache_integrity_mismatch",
                    "A run output is no longer admitted.",
                    "Inspect the retained incident and rebuild explicitly.", 4)
            # The event belongs to this run, even if a parent was checked first.
            results.append({**result, "role": role, "decision": decision})
        candidate={}
        if run[3] is not None:
            from .candidate import read_candidate
            candidate=read_candidate(conn,run[3])
            roots={row['role']:row['node_key'] for row in results}
            require(all(roots.get(row['role'])==row['node_key'] for row in candidate['release_claim']['roots']),
                    'cache_integrity_mismatch','The run candidate roots differ from its recorded nodes.','Investigate the retained candidate and execution records.',4)
            outputs=next(row['outputs'] for row in results if row['stage']=='L')
            observed=[{key:outputs[role][key] for key in ('role','schema_digest','semantic_sha256','row_count')} for role in sorted(outputs)]
            require(c.canonical_bytes(observed)==c.canonical_bytes(candidate['release_claim']['outputs'])
                    and candidate['release_claim']['lock_digest']==lock['lock_digest'],
                    'cache_integrity_mismatch','The candidate claim differs from the run output content.','Investigate the retained candidate and materialization receipts.',4)
        # Finish inspection with an independent full listing and clock check.
        watch.disable()
        store.authorize(conn, lock)
        check_grant_times(lock["grants"])
    return {'schema':'v4.inspect/1','run_id':run_id,'status':run[0],'lock_digest':lock['lock_digest'],'published':False,
            'resumed_from':str(run[2]) if run[2] else None,'nodes':results,**candidate,
            'outputs':next((row['outputs'] for row in results if row['stage']=='L'),{})}
