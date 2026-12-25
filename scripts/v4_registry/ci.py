"""Verify the installed V4 CLI and run the offline suite using owned databases."""
from __future__ import annotations

import argparse
import hashlib
from importlib.metadata import distributions
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import unicodedata

from harness import postgres
from install import verify_runtime


def verify_installed(source: Path, installed: Path):
    """Compare every packaged runtime/resource byte, including extra/missing files."""
    def inventory(directory):
        return {p.relative_to(directory).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in directory.rglob('*') if p.is_file()
                and '__pycache__' not in p.parts and p.name != 'AGENTS.md'}
    expected, actual = inventory(source), inventory(installed)
    if not expected or expected != actual:
        raise RuntimeError('Installed runtime/resource inventory differs from the reviewed checkout')
    return expected


FIXTURE_SCENARIOS = ('clean-1', 'clean-2', 'reuse-1', 'reuse-2',
                     'changed-link', 'reordered', 'recovered')
FIXTURE_RELATIONS = ('capabilities', 'directory', 'lineage', 'notices', 'street',
                     'postcode_evidence', 'postcode_decision', 'spatial')


def prepare_fixture_evidence(evidence: Path):
    """Never allow previous capture files to satisfy this run's acceptance."""
    directories = [evidence / name for name in ('fixture-rows', 'fixture-builds')]
    if any(path.exists() or path.is_symlink() for path in directories):
        raise RuntimeError('Fixture capture directories must be fresh')
    for directory in directories:
        directory.mkdir()


def verify_fixture_evidence(evidence: Path):
    """Require the complete reviewed capture roster before declaring success."""
    expected_rows = {f'{scenario}/{relation}.rows'
                     for scenario in FIXTURE_SCENARIOS for relation in FIXTURE_RELATIONS}
    expected_receipts = {f'{scenario}.json' for scenario in FIXTURE_SCENARIOS}
    for name, expected in (('fixture-rows', expected_rows), ('fixture-builds', expected_receipts)):
        root = evidence / name
        paths = list(root.rglob('*'))
        actual = {path.relative_to(root).as_posix() for path in paths if path.is_file()}
        if (not root.is_dir() or root.is_symlink() or any(path.is_symlink() for path in paths)
                or actual != expected):
            raise RuntimeError(f'Incomplete fixture evidence in {name}: '
                               f'missing={sorted(expected - actual)}, extra={sorted(actual - expected)}')


def run_pytest(root: Path, evidence: Path):
    """Use pytest's reports, including setup skips, to enforce complete acceptance."""
    import pytest
    class RequiredTests:
        def __init__(self):
            self.counts = {'passed':0, 'failed':0, 'skipped':0}

        def pytest_collectreport(self, report):
            if report.failed or report.skipped:
                self.counts[report.outcome] += 1

        def pytest_runtest_logreport(self, report):
            if report.failed or report.skipped or report.when == 'call':
                self.counts[report.outcome] += 1

        def pytest_sessionfinish(self, session):
            self.counts['collected'] = session.testscollected
            if not session.testscollected or not self.counts['passed'] or self.counts['skipped'] or self.counts['failed']:
                session.exitstatus = 1
            (evidence/'pytest-summary.json').write_text(json.dumps(self.counts,sort_keys=True)+'\n')

    return pytest.main([str(root/'tests'),str(root/'pipeline/tests'),'-q','--durations=10',
                        '--junitxml='+str(evidence/'pytest.xml')],plugins=[RequiredTests()])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--postgres-bin', type=Path)
    parser.add_argument('--evidence-dir', required=True, type=Path)
    parser.add_argument('--pytest-only', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    evidence = args.evidence_dir.resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    if args.pytest_only:
        return run_pytest(root, evidence)
    if args.postgres_bin is None:
        parser.error('--postgres-bin is required')
    try:
        verify_runtime(platform.python_implementation(), sys.version_info, unicodedata.unidata_version)
    except ValueError as error:
        parser.error(str(error))
    if (platform.system(), platform.machine()) not in {('Darwin','arm64'), ('Linux','x86_64')}:
        parser.error('CI requires a reviewed macOS arm64 or Linux x86-64 dependency lock')
    import pipeline
    import psycopg
    from pipeline.v4.engines.postgres import engine_fingerprint
    installed = Path(pipeline.__file__).resolve().parent
    if installed.is_relative_to(root):
        raise RuntimeError('CI must import the installed package from outside the checkout')
    manifest = verify_installed(root/'pipeline/src/pipeline', installed)
    cli = Path(sys.executable).parent/'pipeline'
    if not cli.is_file():
        raise RuntimeError('The selected environment does not own an installed pipeline command')
    env = {k:v for k,v in os.environ.items() if not k.startswith(('PYTHON', 'PG', 'PIPELINE_'))}
    env.update(V4_TEST_POSTGRES_BIN=str(args.postgres_bin.resolve()), V4_INSTALLED_CLI=str(cli),
               V4_EVIDENCE=str(evidence))
    receipt = {'schema':'v4.ci/1', 'status':'running',
        'checkout':subprocess.check_output(['git','rev-parse','HEAD'],cwd=root,text=True).strip(),
        'checkout_tree':subprocess.check_output(['git','rev-parse','HEAD^{tree}'],cwd=root,text=True).strip(),
        'python':platform.python_version(), 'unicode':unicodedata.unidata_version,
        'platform':platform.platform(), 'machine':platform.machine(),
        'runner_image':{key:os.environ.get(key) for key in ('ImageOS','ImageVersion','RUNNER_ARCH')},
        'dependencies':dict(sorted((d.metadata['Name'],d.version) for d in distributions())),
        'installed_files':manifest}
    receipt_path = evidence/'verification.json'
    def save():
        receipt_path.write_text(json.dumps(receipt,sort_keys=True,indent=2)+'\n')
    save()
    def run(command, name, cwd):
        with (evidence/name).open('w') as log:
            result = subprocess.run([str(part) for part in command],cwd=cwd,env=env,
                                    stdout=log,stderr=subprocess.STDOUT)
        print((evidence/name).read_text(),end='',flush=True)
        result.check_returncode()
    try:
        prepare_fixture_evidence(evidence)
        with postgres(args.postgres_bin.resolve()) as lab:
            with psycopg.connect(lab['dsn'],autocommit=True) as conn:
                conn.execute('CREATE EXTENSION postgis')
                receipt['engine'] = engine_fingerprint(conn)
                postgis_version = conn.execute('SELECT postgis_lib_version()').fetchone()[0]
                if receipt['engine']['postgres_version_num']//10000 != 18 or not postgis_version.startswith('3.6.'):
                    raise RuntimeError('CI requires PostgreSQL 18 and PostGIS 3.6')
        save()
        with tempfile.TemporaryDirectory(prefix='v4-ci-') as outside:
            run([cli,'v4','--help'],'cli-help.txt',outside)
            run([sys.executable,root/'scripts/v4_registry/check_dependencies.py'],'dependencies.txt',outside)
            run([sys.executable,root/'docs/spec/pipeline_v4/contracts/validate_vectors.py'],'contracts.txt',outside)
        run([sys.executable,__file__,'--pytest-only','--evidence-dir',evidence],'pytest.txt',root)
        receipt['tests'] = json.loads((evidence/'pytest-summary.json').read_text())
        verify_fixture_evidence(evidence)
        receipt['status'] = 'passed'
    except BaseException:
        receipt['status'] = 'failed'
        raise
    finally:
        save()
    print(json.dumps({'status':receipt['status'],'checkout':receipt['checkout'],
                      'installed_files':len(manifest),'tests':receipt['tests']}))
    return 0


if __name__ == '__main__':
    sys.exit(main())
