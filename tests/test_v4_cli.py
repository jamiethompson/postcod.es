"""Actual CLI JSON, safe errors and existing V3 dispatch regression checks."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'pipeline/src'))
from pipeline import cli


class CliTests(unittest.TestCase):
    def invoke(self,args,env=None):
        child_env={k:v for k,v in os.environ.items() if not k.startswith('PG') and not k.startswith('PIPELINE_') and not k.startswith('POSTCODES_')}
        installed=os.environ.get('V4_INSTALLED_CLI')
        executable=[installed] if installed else [sys.executable,'-m','pipeline.cli']
        if installed:
            child_env.pop('PYTHONPATH',None)
        else:
            child_env['PYTHONPATH']=str(ROOT/'pipeline/src')
        child_env.update(env or {})
        return subprocess.run([*executable,*args],cwd='/tmp',env=child_env,capture_output=True,text=True)

    def document(self,result,exit_code):
        self.assertEqual(result.returncode,exit_code,result.stderr+result.stdout)
        self.assertEqual(result.stderr,'')
        doc=json.loads(result.stdout)
        self.assertTrue({'schema','command','status','run_id','release_id','report_path'} <= set(doc))
        self.assertEqual(doc['schema'],'v4.command/1')
        self.assertIsNone(doc['release_id'])
        return doc

    def test_help_and_future_commands(self):
        for args in (['v4','--help'],['v4','doctor','--help'],['v4','migrate','--help'],['v4','lock','--help'],['v4','plan','--help']):
            result=self.invoke(args)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertIn('usage: pipeline v4',result.stdout)
        for name in ('ingest','build','verify','coverage','diff','explain','publish','rollback','status'):
            doc=self.document(self.invoke(['v4',name,'--secret','PASSWORD-CANARY']),2)
            self.assertEqual(doc['error']['code'],'command_unsupported')
            self.assertNotIn('PASSWORD-CANARY',json.dumps(doc))

    def test_v4_help_and_missing_dependency_are_isolated_from_v3_imports(self):
        env={k:v for k,v in os.environ.items() if not k.startswith('PG') and not k.startswith('PIPELINE_')}
        env['PYTHONPATH']=str(ROOT/'pipeline/src')
        result=subprocess.run([sys.executable,'-S','-m','pipeline.cli','v4','--help'],cwd='/tmp',env=env,capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve()
            (root/'v4-target.json').write_text(json.dumps({'schema':'v4.target/1','environment':'lab','database':'fixture','user':'fixture','system_identifier':'123','host':'fixture.invalid','port':5432,'allow_initialise':True}))
            result=subprocess.run([sys.executable,'-S','-m','pipeline.cli','v4','doctor','--environment','lab','--root',str(root)],cwd='/tmp',env={**env,'PIPELINE_DSN':'host=fixture.invalid port=5432 dbname=fixture user=fixture'},capture_output=True,text=True)
            doc=self.document(result,2)
            self.assertEqual(doc['error']['code'],'dependency_missing')

    def test_configuration_no_v3_default_and_argument_redaction(self):
        for argv in (['v4','doctor'],['--dsn','password=PASSWORD-CANARY','v4','doctor']):
            doc=self.document(self.invoke(argv),3)
            self.assertEqual(doc['error']['code'],'target_configuration_missing')
            self.assertNotIn('PASSWORD-CANARY',json.dumps(doc))
        doc=self.document(self.invoke(['v4','doctor','--bad=PASSWORD-CANARY']),2)
        self.assertEqual(doc['error']['code'],'arguments_invalid')
        self.assertNotIn('PASSWORD-CANARY',json.dumps(doc))

    def test_v4_dispatch_never_constructs_v3_defaults(self):
        for argv in (['v4','doctor'],['--dsn','postgresql://user:password@example.invalid/db','v4','doctor'],['--dsn=x','v4','doctor']):
            with patch.object(cli,'_parser',side_effect=AssertionError('V3 parser called')), redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(argv),3)

    def test_unicode_guard_is_local_to_v4(self):
        from pipeline.v4 import cli as v4_cli
        with patch.object(v4_cli.unicodedata,'unidata_version','16.0.0'), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(v4_cli.main(['doctor']),2)
        self.assertEqual(json.loads(output.getvalue())['error']['code'],'unicode_runtime_unsupported')
        self.assertEqual(self.invoke(['--help']).returncode,0)

    def test_actual_local_lock_and_plan(self):
        from v4_policy_fixture import make_request
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve()
            request=make_request(root)
            spec=root/'request.json'; spec.write_text(json.dumps(request))
            out=root/'lock.json'
            common=['--environment','lab','--root',str(root)]
            locked=self.document(self.invoke(['v4','lock','--spec',str(spec),'--out',str(out),*common]),0)
            self.assertTrue(locked['result']['output_written'])
            self.assertEqual(locked['result']['current_grant_state'],'pending')
            frozen=out.read_bytes()
            duplicate=self.document(self.invoke(['v4','lock','--spec',str(spec),'--out',str(out),*common]),2)
            self.assertEqual(duplicate['error']['code'],'lock_already_exists')
            self.assertEqual(out.read_bytes(),frozen)
            planned=self.document(self.invoke(['v4','plan','--lock',str(out),*common]),0)
            self.assertFalse(planned['result']['execution_supported'])
            self.assertEqual(len(planned['result']['nodes']),16)
            self.assertIn('registry_not_checked',planned['result']['nodes'][1]['reason_codes'])
            self.assertFalse(any(p.name.startswith('node-') for p in root.iterdir()))

    def test_target_errors_have_private_minimal_audit(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve()
            doc=self.document(self.invoke(['v4','doctor','--environment','lab','--root',str(root)]),3)
            self.assertEqual(doc['error']['code'],'target_missing')
            audit=json.loads((root/doc['report_path']).read_text())
            self.assertEqual(audit['error_code'],'target_missing')
            self.assertNotIn('detail',audit)
            self.assertEqual((root/doc['report_path']).stat().st_mode & 0o777,0o600)


if __name__=='__main__': unittest.main()
