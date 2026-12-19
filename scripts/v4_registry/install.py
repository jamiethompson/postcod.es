"""Install a hash-locked V4 lab environment without modifying global packages.

Run using a working pip bootstrap interpreter (tested CPython 3.14). The target
interpreter is independently checked and owns every installed console script.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--python',required=True,type=Path,help='CPython 3.15 / Unicode 17 interpreter')
    parser.add_argument('--venv',required=True,type=Path,help='New isolated environment; must not already exist')
    parser.add_argument('--wheelhouse',type=Path,help='Optional predownloaded locked macOS arm64 wheels')
    parser.add_argument('--evidence-dir',type=Path,help='Optional directory retaining the application wheel and install receipt')
    args=parser.parse_args()
    root=Path(__file__).resolve().parents[2]
    env={k:v for k,v in os.environ.items() if not k.startswith('PYTHON')}
    def run(command,**kwargs):
        subprocess.run([str(x) for x in command],env=env,check=True,**kwargs)
    info=json.loads(subprocess.check_output([str(args.python),'-c',
        'import json,platform,sys,sysconfig,unicodedata;print(json.dumps([list(sys.version_info[:2]),unicodedata.unidata_version,sysconfig.get_platform(),platform.machine()]))'],env=env,text=True))
    if info[0] != [3,15] or info[1]!='17.0.0' or info[3]!='arm64' or not info[2].startswith('macosx-'):
        parser.error('This lock supports tested macOS arm64 CPython 3.15 / Unicode 17 only')
    if args.venv.exists():
        parser.error('The destination environment must not exist')
    args.venv=args.venv.resolve()
    run([args.python,'-m','venv','--without-pip',args.venv])
    target=args.venv/'bin/python'
    with tempfile.TemporaryDirectory(prefix='v4-install-') as d:
        temporary=Path(d)
        wheels=temporary/'wheels'
        command=[sys.executable,'-m','pip','download','--require-hashes','--only-binary=:all:',
            '--platform','macosx_11_0_arm64','--python-version','3.15','--implementation','cp','--abi','cp315',
            '--dest',wheels,'-r',root/'scripts/v4_registry/requirements-macos-arm64-py315.lock']
        if args.wheelhouse:
            command += ['--no-index','--find-links',args.wheelhouse.resolve()]
        run(command)
        installer=next(wheels.glob('installer-*.whl'))
        env['PYTHONPATH']=str(installer)
        for wheel in sorted(wheels.glob('*.whl')):
            run([target,'-m','installer',wheel])
        env.pop('PYTHONPATH')
        # Build from the reviewed checkout with the already locked backend;
        # package data is copied into the wheel, independently of repository cwd.
        build_source=temporary/'source'
        shutil.copytree(root/'pipeline',build_source,ignore=lambda directory,names:[name for name in names if name.endswith('.egg-info') or name=='__pycache__' or (name=='build' and Path(directory)==root/'pipeline')])
        run([target,'-c','import setuptools.build_meta; setuptools.build_meta.build_wheel('+repr(str(temporary))+')'],cwd=build_source)
        package=next(temporary.glob('postcodes_pipeline-*.whl'))
        receipt={'schema':'v4.install/1','status':'ok','python':'3.15','unicode':'17.0.0','platform':'macos-arm64',
            'wheel':package.name,'wheel_bytes':package.stat().st_size,'wheel_sha256':hashlib.sha256(package.read_bytes()).hexdigest(),
            'dependency_lock_sha256':hashlib.sha256((root/'scripts/v4_registry/requirements-macos-arm64-py315.lock').read_bytes()).hexdigest()}
        run([target,'-m','installer',package])
        run([args.venv/'bin/pipeline','v4','--help'],cwd=temporary)
        run([target,root/'scripts/v4_registry/check_dependencies.py'],cwd=temporary)
        run([target,'-c','from pipeline.v4.migrations import discover; assert discover(); from importlib.resources import files; assert files("pipeline.v4").joinpath("contracts/relation-schemas-v1.json").is_file()'],cwd=temporary)
        if args.evidence_dir:
            args.evidence_dir.mkdir(parents=True,exist_ok=True)
            shutil.copy2(package,args.evidence_dir/package.name)
            (args.evidence_dir/'install.json').write_text(json.dumps(receipt,sort_keys=True,indent=2)+'\n')
    print(json.dumps(receipt))


if __name__=='__main__': main()
