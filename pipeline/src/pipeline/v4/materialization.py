"""Verify PostgreSQL relation contracts and actual ordered binary COPY streams."""
from __future__ import annotations

import hashlib
from functools import lru_cache

from psycopg import sql

from . import canonical as c
from .errors import require
from .identity import ordered_relation_chunks, relation_bytes
from .relations import relation_bundle, schema_digest


@lru_cache(maxsize=1)
def bundle():
    return relation_bundle()


def output_names(stage):
    return tuple(bundle()['stage_outputs'][stage])


def qualified(table):
    return sql.Identifier(*table)


def ordered_select(relation,table):
    descriptor=bundle()['relations'][relation]
    fields={field['name']:field for field in descriptor['fields']}
    order=[]
    for key in descriptor['order_by']:
        expression=sql.Identifier(key['field'])
        if fields[key['field']]['type']=='text':
            expression=sql.SQL('{} COLLATE "C"').format(expression)
        order.append(sql.SQL('{} {} NULLS {}').format(expression,sql.SQL(key['direction'].upper()),sql.SQL(key['nulls'].upper())))
    query=sql.SQL('SELECT {} FROM {}').format(sql.SQL(',').join(sql.Identifier(name) for name in fields),qualified(table))
    if order:
        query+=sql.SQL(' ORDER BY {}').format(sql.SQL(',').join(order))
    return query


def _validated_rows(relation,descriptor,values_iter,*,ascii_keys=False):
    contract=bundle()
    text_keys=[field['name'] for field in descriptor['fields'] if field['type']=='text' and
               any(key['field']==field['name'] for key in descriptor['order_by'])] if ascii_keys else []
    for values in values_iter:
        values=[c.fixed_decimal(value,int(field['type'].split(':')[1]))
                if value is not None and field['type'].startswith('decimal:') else value
                for field,value in zip(descriptor['fields'],values)]
        row=dict(zip((field['name'] for field in descriptor['fields']),values))
        for key in text_keys:
            require(isinstance(row[key],str) and row[key].isascii(),
                    detail='Intake relation order keys must be ASCII identifiers.')
        for field,enum in contract['enum_bindings'].get(relation,{}).items():
            require(row[field] is None or row[field] in contract['enums'][enum])
        for field,enum in contract['array_enum_bindings'].get(relation,{}).items():
            require(isinstance(row[field],list) and all(value in contract['enums'][enum] for value in row[field]))
        for field in contract['constraints']['set_arrays']:
            if field in row and not (relation=='policy' and field=='purposes'):
                c.ordered(row[field],lambda item:c.canonical_bytes(item))
        for field in contract['constraints']['numeric_set_arrays']:
            if field in row:
                require(isinstance(row[field],list))
                for value in row[field]: c.int64(value,minimum=1)
                c.ordered(row[field],lambda item:item)
        for first,second in contract['constraints']['paired_nulls'].get(relation,[]):
            require((row[first] is None)==(row[second] is None))
        for label,minimum in (('positive_int64_fields',1),('nonnegative_int64_fields',0)):
            for field in contract['constraints'][label]:
                if field in row and row[field] is not None: c.int64(row[field],minimum=minimum)
        yield values


def verify_relation(conn,relation,table):
    descriptor=bundle()['relations'][relation]
    columns=conn.execute('''SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnotnull
        FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class t ON t.oid=a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        WHERE n.nspname=%s AND t.relname=%s AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum''',table).fetchall()
    expected=[]
    for field in descriptor['fields']:
        kind=field['type']
        datatype={'text':'text','int64':'bigint','boolean':'boolean','json':'jsonb'}.get(kind)
        if kind.startswith('decimal:'):
            datatype=f'numeric(38,{kind.split(":")[1]})'
        expected.append((field['name'],datatype,not field['nullable']))
    require(columns==expected,'schema_mismatch','A materialized relation has different columns, types or nullability.','Restore the reviewed stage implementation.')
    metadata=conn.execute('''SELECT t.oid,t.relpersistence,t.relkind FROM pg_catalog.pg_class t
        JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=%s AND t.relname=%s''',table).fetchone()
    require(metadata and metadata[1:] == ('p','r'),'cache_integrity_mismatch','A materialized relation is missing or is not a durable ordinary table.','Rebuild explicitly into new attempt-private tables.',4)
    query=ordered_select(relation,table)
    row_count=0
    semantic=hashlib.sha256()
    text_keys={field['name'] for field in descriptor['fields'] if field['type']=='text'
               and any(key['field']==field['name'] for key in descriptor['order_by'])}
    def stream_semantic(selected,check_keys):
        digest=hashlib.sha256()
        count=0
        class ReplayNeeded(Exception):
            pass
        with conn.cursor(name='v4_relation_verification') as cursor:
            cursor.itersize=512
            cursor.execute(selected)
            def checked_rows():
                nonlocal count
                for row in _validated_rows(relation,descriptor,cursor,ascii_keys=relation in ('source','quarantine')):
                    if check_keys and any(value != c.normalized(value) for field,value in zip(descriptor['fields'],row)
                                          if field['name'] in text_keys):
                        raise ReplayNeeded
                    count+=1
                    yield row
            try:
                for chunk in ordered_relation_chunks(descriptor,checked_rows()):
                    digest.update(chunk)
            except ReplayNeeded:
                return None
        return count,digest
    streamed=stream_semantic(query,True)
    needs_replay=streamed is None
    temporary='v4_canonical_receipt'
    created=False
    try:
        if needs_replay:
            from psycopg.types.json import Jsonb
            conn.execute(sql.SQL('CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DROP').format(
                sql.Identifier("pg_temp",temporary),qualified(table)))
            created=True
            with conn.cursor(name='v4_relation_replay') as source, conn.cursor() as target:
                source.itersize=512
                source.execute(query)
                while True:
                    batch=source.fetchmany(512)
                    if not batch:
                        break
                    with target.copy(sql.SQL('COPY {} FROM STDIN').format(sql.Identifier('pg_temp',temporary))) as copy:
                        for values in batch:
                            copy.write_row([c.normalized(value) if field['name'] in text_keys else
                                            Jsonb(value) if field['type']=='json' and value is not None else value
                                            for field,value in zip(descriptor['fields'],values)])
            streamed=stream_semantic(ordered_select(relation,('pg_temp',temporary)),False)
        row_count,semantic=streamed
    finally:
        from psycopg.pq import TransactionStatus
        if created and conn.info.transaction_status != TransactionStatus.INERROR:
            conn.execute(sql.SQL('DROP TABLE {}').format(sql.Identifier('pg_temp',temporary)))
    physical=hashlib.sha256()
    byte_count=0
    with conn.cursor() as cur:
        with cur.copy(sql.SQL('COPY ({}) TO STDOUT WITH (FORMAT BINARY)').format(query)) as copy:
            for chunk in copy:
                physical.update(chunk); byte_count+=len(chunk)
    # Additional relation-specific rules remain checked independently of hashes.
    for key in bundle()['constraints']['unique_keys'].get(relation,[]):
        fields=sql.SQL(',').join(sql.Identifier(name) for name in key)
        duplicate=conn.execute(sql.SQL('SELECT 1 FROM {} GROUP BY {} HAVING count(*)>1 LIMIT 1').format(qualified(table),fields)).fetchone()
        require(duplicate is None,'schema_mismatch','A materialized relation violates its unique key.','Correct the stage output before committing.')
    return {'role':relation,'table_schema':table[0],'table_name':table[1],'table_oid':metadata[0],
            'schema_digest':schema_digest(relation),'row_count':row_count,'semantic_sha256':semantic.hexdigest(),
            'physical_sha256':physical.hexdigest(),'byte_count':byte_count}


def summarize(outputs):
    def digest(selected):
        return c.canonical_digest({'schema':'v4.materialized-node/1','outputs':[
            {key:row[key] for key in ('role','schema_digest','semantic_sha256','row_count')}
            for row in sorted(selected,key=lambda item:item['role'].encode())]})
    semantic=digest(outputs)
    lineage=digest([row for row in outputs if row['role'] in ('source','evidence','parent','influence','lineage')])
    physical=c.canonical_digest({'schema':'v4.postgres-copy-set/1','outputs':[
        {'role':row['role'],'physical_sha256':row['physical_sha256'],'byte_count':row['byte_count']}
        for row in sorted(outputs,key=lambda item:item['role'].encode())]})
    return semantic,lineage,physical
