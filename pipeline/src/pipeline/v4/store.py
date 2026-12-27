"""PostgreSQL operational leases and immutable materialization admission."""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import platform
import re
import uuid

from psycopg import sql
from psycopg.types.json import Jsonb

from . import canonical as c
from .errors import V4Error, require
from . import materialization as physical
from .registry import connection, locked_current_grants, inspect
from .service import validate_lock
from .authorization import RunAuthorization
from .policy import check_grant_times
from .engines.postgres import engine_fingerprint, normalize_postgis_version


def lease_conflict():
    raise V4Error('lease_conflict','The writer lease is stale, expired or owned by another attempt.','Wait for the current attempt or acquire a new fenced lease.',6)


class PostgresStore:
    def __init__(self,dsn,selected):
        self.dsn = dsn
        self.selected = selected
        self._run = None

    def prepare_run(self, conn, lock, watch):
        """Validate once, then give both workers the same read-only declarations."""
        self._run = RunAuthorization(conn, self.selected, lock, watch)
        return self._run.lock

    @contextmanager
    def connect(self):
        with connection(self.dsn) as conn:
            conn.execute("SELECT pg_catalog.set_config('lock_timeout','5s',true)")
            conn.execute("SELECT pg_catalog.set_config('statement_timeout','120s',true)")
            inspect(conn,self.selected)
            require(conn.execute("SELECT to_regclass('v4_meta.materialization')").fetchone()[0] is not None,
                    'migration_required','M2 migrations are required.','Run the reviewed V4 migration command before execution.')
            yield conn

    def check_grant_times(self, lock):
        if self._run is not None and self._run.lock is lock:
            self._run.grant_window.check()
        else:
            check_grant_times(lock["grants"])

    def authorize(self, conn, lock):
        try:
            if self._run is not None and self._run.lock is lock:
                return self._run.recheck(conn)
            # Standalone callers may edit ordinary dictionaries between calls.
            records = locked_current_grants(conn, (record['id'] for record in lock['grants']))
            validate_lock(lock, environment=self.selected.environment, root=self.selected.root,
                          grant_records=records)
            return records
        except V4Error as error:
            # Authorization checks shared inputs and definitions. A refusal
            # applies to every job, including when inspecting a cached parent.
            error.stops_run = True
            raise

    def register_run(self,conn,lock,*,run_id,checkout,actor):
        require(re.fullmatch(r'[0-9a-f]{40}',checkout) is not None,'checkout_invalid','A full reviewed checkout revision is required.','Pass --checkout with the exact source revision.')
        self.authorize(conn,lock)
        conn.execute('INSERT INTO v4_meta.input_lock VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                     (lock['lock_digest'],Jsonb(lock['lock']),lock['profile'],Jsonb(lock['scope'])))
        saved=conn.execute('SELECT manifest FROM v4_meta.input_lock WHERE lock_digest=%s',(lock['lock_digest'],)).fetchone()[0]
        require(c.canonical_bytes(saved)==c.canonical_bytes(lock['lock']),'lock_digest_mismatch','Registered lock metadata differs.','Restore the immutable lock.')
        grants={record['id']:record for record in lock['grants']}
        grant_digests={key:c.canonical_digest(grant) for key,grant in grants.items()}
        for item in lock['inputs']:
            source=item['envelope']
            conn.execute('''INSERT INTO v4_meta.source_file(input_id,role,member,layer,source,source_release,bytes,member_hash,schema_digest,input_envelope)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
                (item['input_id'],source['role'],source['member'],source['layer'],source['product'],source['source_release'],source['bytes'],source['member_sha256'],source['mapping_digest'],Jsonb(source)))
            existing=conn.execute('SELECT input_envelope FROM v4_meta.source_file WHERE input_id=%s',(item['input_id'],)).fetchone()[0]
            require(c.canonical_bytes(existing)==c.canonical_bytes(source),'schema_mismatch','Registered source identity is inconsistent.','Investigate the immutable input registry.')
            grant=grants[item['grant_id']]
            conn.execute('INSERT INTO v4_meta.lock_input VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                         (lock['lock_digest'],item['role'],item['input_id'],grant['id'],grant['revision'],grant_digests[grant['id']]))
            membership=conn.execute('SELECT input_id,grant_id,grant_revision,grant_digest FROM v4_meta.lock_input WHERE lock_digest=%s AND role=%s',(lock['lock_digest'],item['role'])).fetchone()
            require(membership==(item['input_id'],grant['id'],grant['revision'],grant_digests[grant['id']]),'provenance_broken','A registered lock membership conflicts with its immutable declaration.','Investigate the retained input and grant records.',4)
        conn.execute('''INSERT INTO v4_meta.run(run_id,profile,checkout,lock_hash,machine_fingerprint,engine_fingerprint,actor,state)
            VALUES(%s,%s,%s,%s,%s,%s,%s,'running')''',
            (run_id,lock['profile'],checkout,lock['lock_digest'],Jsonb({'python':platform.python_version(),'unicode':c.UNICODE_VERSION}),Jsonb(engine_fingerprint(conn)),actor))

    def finish_run(self,run_id,*,error_code=None):
        with self.connect() as conn:
            conn.execute('UPDATE v4_meta.run SET state=%s,error_code=%s,ended_at=clock_timestamp() WHERE run_id=%s',
                         ('failed' if error_code else 'complete',error_code,run_id))

    def acquire(self,run_id,node,*,owner,lease_timeout_ms=30000,decision='miss'):
        require(type(lease_timeout_ms) is int and 100<=lease_timeout_ms<=300000)
        key=node['node_key']
        with self.connect() as conn:
            # Full key remains the authority; 64-bit collisions only serialize.
            lock_key=int.from_bytes(hashlib.sha256(key.encode()).digest()[:8],signed=True)
            conn.execute('SELECT pg_advisory_xact_lock(%s)',(lock_key,))
            conn.execute("INSERT INTO v4_meta.node(node_key,manifest,schema_digest,state) VALUES(%s,%s,%s,'pending') ON CONFLICT DO NOTHING",
                         (key,Jsonb(node['envelope']),node['envelope']['output_schema_digest']))
            original=conn.execute('SELECT manifest FROM v4_meta.node WHERE node_key=%s',(key,)).fetchone()[0]
            require(c.canonical_bytes(original)==c.canonical_bytes(node['envelope']),'cache_integrity_mismatch','Node key metadata conflicts with the reviewed plan.','Investigate the immutable identity.',4)
            blocked=conn.execute('SELECT i.code FROM v4_meta.node_admission a JOIN v4_meta.materialization_incident i USING(incident_id) WHERE a.node_key=%s',(key,)).fetchone()
            require(not blocked or blocked[0]!='determinism_incident','determinism_incident','This node has an unresolved same-key disagreement.','Preserve the incident; a matching retry cannot resolve nondeterminism.',4)
            lease=conn.execute('SELECT expires_at>clock_timestamp() FROM v4_meta.lease WHERE node_key=%s FOR UPDATE',(key,)).fetchone()
            if lease and lease[0]: lease_conflict()
            conn.execute("UPDATE v4_meta.attempt SET state='abandoned',ended_at=clock_timestamp(),error_code='lease_expired' WHERE node_key=%s AND state='running'",(key,))
            number=conn.execute('SELECT COALESCE(max(try_number),0)+1 FROM v4_meta.attempt WHERE run_id=%s AND node_key=%s',(run_id,key)).fetchone()[0]
            conn.execute('''INSERT INTO v4_meta.attempt(run_id,node_key,try_number,heartbeat,cache_decision,timing,resource_metrics,output_refs)
                VALUES(%s,%s,%s,clock_timestamp(),%s,'{}','{}','{}')''',(run_id,key,number,decision))
            row=conn.execute('''INSERT INTO v4_meta.lease(node_key,run_id,try_number,owner,fence,issued_at,expires_at)
                VALUES(%s,%s,%s,%s,nextval('v4_meta.lease_fence_counter'),clock_timestamp(),clock_timestamp()+(%s*interval '1 millisecond'))
                ON CONFLICT(node_key) DO UPDATE SET run_id=EXCLUDED.run_id,try_number=EXCLUDED.try_number,owner=EXCLUDED.owner,
                fence=EXCLUDED.fence,issued_at=EXCLUDED.issued_at,expires_at=EXCLUDED.expires_at
                RETURNING node_key,run_id,try_number,owner,fence,issued_at,expires_at''',(key,run_id,number,owner,lease_timeout_ms)).fetchone()
            return self.lease_dict(row)

    @staticmethod
    def lease_dict(row):
        return dict(schema='v4.lease/1',**{key:(str(value) if key=='run_id' else value.isoformat().replace('+00:00','Z') if key in ('issued_at','expires_at') else value)
            for key,value in zip(('node_key','run_id','try_number','owner','fence','issued_at','expires_at'),row)})

    def check_fence(self,conn,claim):
        row=conn.execute('''SELECT run_id::text,try_number,owner,fence,expires_at>clock_timestamp()
                           FROM v4_meta.lease WHERE node_key=%s FOR UPDATE''',(claim['node_key'],)).fetchone()
        if row is None or row[:4]!=(claim['run_id'],claim['try_number'],claim['owner'],claim['fence']) or not row[4]:
            lease_conflict()

    def heartbeat(self,claim,*,lease_timeout_ms=30000):
        require(type(lease_timeout_ms) is int and 100<=lease_timeout_ms<=300000)
        with self.connect() as conn:
            self.check_fence(conn,claim)
            row=conn.execute('''UPDATE v4_meta.lease SET expires_at=clock_timestamp()+(%s*interval '1 millisecond')
                WHERE node_key=%s RETURNING node_key,run_id,try_number,owner,fence,issued_at,expires_at''',(lease_timeout_ms,claim['node_key'])).fetchone()
            conn.execute('UPDATE v4_meta.attempt SET heartbeat=clock_timestamp() WHERE run_id=%s AND node_key=%s AND try_number=%s',
                         (claim['run_id'],claim['node_key'],claim['try_number']))
            return self.lease_dict(row)

    def private_tables(self,claim,stage):
        identity={key:claim[key] for key in ('run_id','node_key','try_number')}
        prefix='a_'+c.canonical_digest(identity)[:24]+'_'
        return {role:('v4_work',prefix+role) for role in physical.output_names(stage)}

    def fail_attempt(self,claim,error_code):
        with self.connect() as conn:
            conn.execute("UPDATE v4_meta.attempt SET state='failed',ended_at=clock_timestamp(),error_code=%s WHERE run_id=%s AND node_key=%s AND try_number=%s AND state='running'",
                         (error_code,claim['run_id'],claim['node_key'],claim['try_number']))
            conn.execute('''UPDATE v4_meta.lease SET expires_at=greatest(clock_timestamp(),issued_at+interval '1 microsecond')
                WHERE node_key=%s AND run_id=%s AND try_number=%s AND fence=%s''',
                (claim['node_key'],claim['run_id'],claim['try_number'],claim['fence']))

    def incident(self,node_key,materialization_id,code,receipt):
        identifier=str(uuid.uuid4())
        with self.connect() as conn:
            conn.execute('INSERT INTO v4_meta.materialization_incident(incident_id,node_key,materialization_id,code,receipt) VALUES(%s,%s,%s,%s,%s)',
                         (identifier,node_key,materialization_id,code,Jsonb(receipt)))
            if materialization_id is not None:
                conn.execute("UPDATE v4_meta.node_admission SET state='quarantined',incident_id=%s WHERE node_key=%s AND materialization_id=%s AND NOT EXISTS (SELECT 1 FROM v4_meta.materialization_incident i WHERE i.incident_id=node_admission.incident_id AND i.code='determinism_incident')",
                             (identifier,node_key,materialization_id))
        return identifier

    def ancestor_tables(self,conn,node,materialization_id=None):
        if materialization_id is None:
            pending=[(item['key'],None) for item in node['envelope']['dependencies'] if item['kind']=='node']
        else:
            pending=conn.execute('SELECT parent_node_key,parent_materialization_id FROM v4_meta.materialization_parent WHERE materialization_id=%s',(materialization_id,)).fetchall()
        result={}
        while pending:
            key,receipt=pending.pop()
            if key in result: continue
            if receipt is None:
                row=conn.execute("SELECT materialization_id,state FROM v4_meta.node_admission WHERE node_key=%s",(key,)).fetchone()
                require(row and row[1]=='admitted','cache_integrity_mismatch','A required ancestor has no admitted materialization.','Inspect its incident and explicitly rebuild.',4)
                receipt=row[0]
            records=conn.execute('SELECT role,table_schema,table_name FROM v4_meta.materialized_relation WHERE materialization_id=%s',(receipt,)).fetchall()
            result[key]={role:(schema,table) for role,schema,table in records}
            pending.extend(conn.execute('SELECT parent_node_key,parent_materialization_id FROM v4_meta.materialization_parent WHERE materialization_id=%s',(receipt,)).fetchall())
        return result

    def verified(self,conn,node,lock,_visited=None,*,materialization_id=None,historical=False,_observation=None):
        _visited={} if _visited is None else _visited
        visit_key=(node['node_key'],str(materialization_id),historical)
        if visit_key in _visited: return _visited[visit_key]
        self.authorize(conn,lock)
        from .identity import identity_digest
        require(identity_digest(node['envelope'])==node['node_key'],'cache_integrity_mismatch','A node envelope differs from its full digest.','Investigate the immutable node registry.',4)
        current=conn.execute('SELECT materialization_id,state FROM v4_meta.node_admission WHERE node_key=%s FOR SHARE',(node['node_key'],)).fetchone()
        if materialization_id is None:
            if current is None: return None
            materialization_id=current[0]
        if _observation is not None:
            _observation['materialization_id']=str(materialization_id)
        blocked=conn.execute('SELECT i.code FROM v4_meta.node_admission a JOIN v4_meta.materialization_incident i USING(incident_id) WHERE a.node_key=%s',(node['node_key'],)).fetchone()
        if not historical:
            require(not blocked or blocked[0]!='determinism_incident','determinism_incident','This node has an unresolved same-key disagreement.','Preserve the incident; a matching retry cannot resolve nondeterminism.',4)
            require(current and current[1]=='admitted','cache_integrity_mismatch','A prior integrity incident quarantined this node.','Use explicit --rebuild for physical damage; investigate determinism incidents.',4)
        admission=conn.execute('SELECT materialization_id,manifest,semantic_hash,lineage_hash,physical_hash FROM v4_meta.materialization WHERE node_key=%s AND materialization_id=%s',(node['node_key'],materialization_id)).fetchone()
        require(admission is not None,'cache_integrity_mismatch','The exact recorded materialization is missing.','Investigate its immutable run receipt.',4)
        identifier,manifest,semantic,lineage,physical_hash=admission
        rows=conn.execute('''SELECT role,table_schema,table_name,table_oid,schema_digest,row_count,semantic_hash,physical_hash,byte_count
            FROM v4_meta.materialized_relation WHERE materialization_id=%s ORDER BY role COLLATE "C"''',(identifier,)).fetchall()
        require([row[0] for row in rows]==sorted(physical.output_names(node['stage'])),'cache_integrity_mismatch','The committed output roster is incomplete.','Rebuild explicitly into new tables.',4)
        observed=[]
        for row in rows:
            role,schema,table,oid,schema_hash,count,semantic_hash,dump_hash,size=row
            present=conn.execute('SELECT to_regclass(%s)',(sql.Identifier(schema,table).as_string(conn),)).fetchone()[0]
            require(present is not None,'cache_integrity_mismatch','A committed table is missing.','Use an explicit rebuild into new tables.',4)
            conn.execute(sql.SQL('LOCK TABLE {} IN SHARE MODE').format(sql.Identifier(schema,table)))
            try:
                value=physical.verify_relation(conn,role,(schema,table))
            except V4Error as error:
                # This boundary reads committed storage, never a new input or
                # policy declaration. Invalid decoded JSON is physical damage.
                raise V4Error('cache_integrity_mismatch','Stored relation content violates its canonical schema.','Preserve its receipt and explicitly rebuild physical damage.',4) from None
            expected=(oid,schema_hash,count,semantic_hash,dump_hash,size)
            actual=tuple(value[key] for key in ('table_oid','schema_digest','row_count','semantic_sha256','physical_sha256','byte_count'))
            require(actual==expected,'cache_integrity_mismatch','Committed physical content or schema differs from its retained receipt.','Use explicit --rebuild; never overwrite the original evidence.',4)
            observed.append(value)
        require(physical.summarize(observed)==(semantic,lineage,physical_hash),'cache_integrity_mismatch','The output-set receipt conflicts with its relations.','Investigate the retained materialization evidence.',4)
        registered=conn.execute('SELECT manifest,semantic_hash,lineage_hash FROM v4_meta.node WHERE node_key=%s',(node['node_key'],)).fetchone()
        require(c.canonical_bytes(registered[0])==c.canonical_bytes(node['envelope']) and registered[1:]==(semantic,lineage),
                'cache_integrity_mismatch','The admitted replica conflicts with immutable node identity.','Investigate the retained node and materialization.',4)
        parent_receipts=conn.execute('SELECT parent_role,parent_node_key,parent_materialization_id FROM v4_meta.materialization_parent WHERE materialization_id=%s ORDER BY parent_role COLLATE "C"',(identifier,)).fetchall()
        expected_parents=sorted((item['role'],item['key']) for item in node['envelope']['dependencies'] if item['kind']=='node')
        require([(role,key) for role,key,receipt in parent_receipts]==expected_parents,'provenance_broken','Recorded parent replicas differ from the pinned dependency roles.','Investigate the immutable materialization receipts.',4)
        for role,key,receipt in parent_receipts:
            parent=conn.execute('SELECT manifest FROM v4_meta.node WHERE node_key=%s',(key,)).fetchone()
            require(parent is not None,'provenance_broken','A declared parent node is missing.','Rebuild the full graph.',4)
            checked=self.verified(conn,{'role':role,'stage':parent[0]['stage'],'node_key':key,'envelope':parent[0]},lock,_visited,materialization_id=receipt,historical=historical)
            require(checked is not None,'cache_integrity_mismatch','A recorded parent replica is unavailable.','Investigate its producing receipt.',4)
        edges=conn.execute('SELECT parent_role,parent_key FROM v4_meta.edge WHERE child_key=%s ORDER BY parent_role COLLATE "C"',(node['node_key'],)).fetchall()
        require(edges==sorted((item['role'],item['key']) for item in node['envelope']['dependencies'] if item['kind']=='node'),
                'provenance_broken','Node dependency edges differ from the pinned identity.','Investigate the immutable graph.',4)
        from .stage_validation import validate
        validate(conn,node,lock,{row['role']:(row['table_schema'],row['table_name']) for row in observed},self.ancestor_tables(conn,node,identifier),root=self.selected.root)
        result={'role':node['role'],'stage':node['stage'],'node_key':node['node_key'],'materialization_id':str(identifier),
                'semantic_sha256':semantic,'lineage_sha256':lineage,'physical_sha256':physical_hash,
                'outputs':{row['role']:row for row in observed},'superseded':current is not None and current[0]!=identifier,
                'admission_state':current[1] if current else 'missing'}
        _visited[visit_key]=result
        # A current-admission lookup has now pinned a concrete replica.
        # A later parent edge can reuse only that exact identity.
        _visited[(node['node_key'], str(identifier), historical)] = result
        return result

    def commit_materialization(self,conn,node,claim,tables,lock):
        if claim['node_key']!=node['node_key']: lease_conflict()
        self.authorize(conn,lock)
        require(set(tables)==set(physical.output_names(node['stage'])),'schema_mismatch','The output relation roster is incomplete.','Materialize every declared stage output.')
        outputs=[physical.verify_relation(conn,role,tables[role]) for role in sorted(tables)]
        from .stage_validation import validate
        validate(conn,node,lock,tables,self.ancestor_tables(conn,node),root=self.selected.root)
        semantic,lineage,dump_hash=physical.summarize(outputs)
        self.check_fence(conn,claim)
        original=conn.execute('SELECT state,semantic_hash,lineage_hash FROM v4_meta.node WHERE node_key=%s FOR UPDATE',(node['node_key'],)).fetchone()
        mismatch=original[0]=='complete' and original[1:]!=(semantic,lineage)
        prior=conn.execute('SELECT a.materialization_id,a.state,i.code FROM v4_meta.node_admission a LEFT JOIN v4_meta.materialization_incident i USING(incident_id) WHERE a.node_key=%s FOR UPDATE OF a',(node['node_key'],)).fetchone()
        require(not prior or prior[2]!='determinism_incident','determinism_incident','This node has an unresolved same-key disagreement.','Preserve the incident; a matching retry cannot resolve nondeterminism.',4)
        self.check_grant_times(lock)
        identifier=str(uuid.uuid4())
        manifest={'schema':'v4.materialization/1','node_key':node['node_key'],'outputs':outputs,
                  'physical_encoding':'postgres-ordered-copy-binary/1','repair_of':str(prior[0]) if prior else None}
        conn.execute('''INSERT INTO v4_meta.materialization(materialization_id,node_key,run_id,try_number,semantic_hash,lineage_hash,physical_hash,manifest)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s)''',(identifier,node['node_key'],claim['run_id'],claim['try_number'],semantic,lineage,dump_hash,Jsonb(manifest)))
        for dependency in node['envelope']['dependencies']:
            if dependency['kind']=='node':
                parent=conn.execute("SELECT materialization_id FROM v4_meta.node_admission WHERE node_key=%s AND state='admitted' FOR SHARE",(dependency['key'],)).fetchone()
                require(parent is not None,'cache_integrity_mismatch','A consumed parent lost admission.','Rebuild the complete dependency graph.',4)
                conn.execute('INSERT INTO v4_meta.materialization_parent VALUES(%s,%s,%s,%s)',(identifier,dependency['role'],dependency['key'],parent[0]))
        for row in outputs:
            conn.execute('INSERT INTO v4_meta.materialized_relation VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                         (identifier,row['role'],row['table_schema'],row['table_name'],row['table_oid'],row['schema_digest'],row['row_count'],row['semantic_sha256'],row['physical_sha256'],row['byte_count']))
            # Stage writes finish before immutable admission; future cache reads
            # still rehash real contents and detect administrative tampering.
            table=sql.Identifier(row['table_schema'],row['table_name'])
            conn.execute(sql.SQL('CREATE TRIGGER immutable_rows BEFORE INSERT OR UPDATE OR DELETE ON {} FOR EACH ROW EXECUTE FUNCTION v4_meta.append_only()').format(table))
            conn.execute(sql.SQL('CREATE TRIGGER immutable_truncate BEFORE TRUNCATE ON {} FOR EACH STATEMENT EXECUTE FUNCTION v4_meta.append_only()').format(table))
        if mismatch:
            incident_id=str(uuid.uuid4())
            conn.execute('INSERT INTO v4_meta.materialization_incident(incident_id,node_key,materialization_id,code,receipt) VALUES(%s,%s,%s,%s,%s)',
                (incident_id,node['node_key'],identifier,'determinism_incident',Jsonb({'expected_semantic':original[1],'expected_lineage':original[2],'observed_semantic':semantic,'observed_lineage':lineage})))
            conn.execute("UPDATE v4_meta.node_admission SET state='quarantined',incident_id=%s WHERE node_key=%s",(incident_id,node['node_key']))
            decision='determinism_incident'
        else:
            if original[0]!='complete':
                for dependency in node['envelope']['dependencies']:
                    if dependency['kind']=='node':
                        conn.execute('INSERT INTO v4_meta.edge VALUES(%s,%s,%s)',(node['node_key'],dependency['key'],dependency['role']))
                conn.execute("UPDATE v4_meta.node SET state='complete',storage_uri=%s,durability='logged',row_count=%s,byte_count=%s,physical_hash=%s,semantic_hash=%s,lineage_hash=%s WHERE node_key=%s",
                    ('postgres-materialization:'+identifier,sum(row['row_count'] for row in outputs),sum(row['byte_count'] for row in outputs),dump_hash,semantic,lineage,node['node_key']))
            conn.execute('''INSERT INTO v4_meta.node_admission(node_key,materialization_id,state) VALUES(%s,%s,'admitted')
                ON CONFLICT(node_key) DO UPDATE SET materialization_id=EXCLUDED.materialization_id,state='admitted',incident_id=NULL''',(node['node_key'],identifier))
            decision='recovered' if prior and prior[1]=='quarantined' else 'replayed' if original[0]=='complete' else 'materialized'
        conn.execute('''UPDATE v4_meta.attempt SET state=%s,ended_at=clock_timestamp(),error_code=%s,output_refs=%s
            WHERE run_id=%s AND node_key=%s AND try_number=%s''',
            ('failed' if mismatch else 'complete','determinism_incident' if mismatch else None,Jsonb({'materialization_id':identifier,'decision':decision}),claim['run_id'],claim['node_key'],claim['try_number']))
        self.check_fence(conn,claim)
        # Receipt writes and trigger creation can outlast a permission.
        self.check_grant_times(lock)
        conn.execute("UPDATE v4_meta.lease SET expires_at=greatest(clock_timestamp(),issued_at+interval '1 microsecond') WHERE node_key=%s",(node['node_key'],))
        return {'role':node['role'],'stage':node['stage'],'node_key':node['node_key'],'decision':decision,'materialization_id':identifier,
                'semantic_sha256':semantic,'lineage_sha256':lineage,'physical_sha256':dump_hash,'outputs':{row['role']:row for row in outputs}}

    def record_run_node(self,conn,run_id,result):
        conn.execute('INSERT INTO v4_meta.run_node(run_id,node_role,node_key,materialization_id,decision) VALUES(%s,%s,%s,%s,%s)',
                     (run_id,result['role'],result['node_key'],result['materialization_id'],result['decision']))

    def reuse_if_verified(self, run_id, node, lock):
        """Record the exact copy while the grant, admission and table locks still hold."""
        observation = {}
        try:
            with self.connect() as conn:
                result = self.verified(conn, node, lock, _observation=observation)
                if result is None:
                    return None
                result['decision'] = 'verified_reuse'
                self.record_run_node(conn, run_id, result)
                # A lock prevents replacement of a grant, but time can still
                # pass during verification or the final run history write.
                self.check_grant_times(lock)
                return result
        except V4Error as error:
            # A parent can discover a shared refusal after we observed the
            # outer copy. That refusal says nothing about the copy's health.
            if error.stops_run:
                raise
            identifier = observation.get('materialization_id')
            if identifier is not None and error.code in ('cache_integrity_mismatch','schema_mismatch','provenance_broken','lineage_mismatch'):
                self.incident(node['node_key'],identifier,'cache_integrity_mismatch',{'failure_code':error.code})
                raise V4Error('cache_integrity_mismatch','The committed materialization failed physical validation.','Use explicit --rebuild to compare a replacement while retaining history.',4) from None
            raise
