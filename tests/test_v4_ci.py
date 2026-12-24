"""CI must reject omitted package bytes and deceptively green skipped suites."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'scripts/v4_registry'))
spec = importlib.util.spec_from_file_location('v4_ci', ROOT/'scripts/v4_registry/ci.py')
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


class InstalledAcceptanceGates(unittest.TestCase):
    def test_installer_selects_only_exact_reviewed_runtime_platforms(self):
        import install
        linux = dict(implementation='CPython', version=[3,15,0], unicode='17.0.0',
                     platform='linux-x86_64', machine='x86_64', libc=['glibc', '2.17'],
                     free_threaded=False)
        self.assertEqual(install.select_platform(linux),
                         ('linux-x86_64', 'manylinux_2_17_x86_64'))
        mac = dict(linux, platform='macosx-11.0-arm64', machine='arm64', libc=['', ''])
        self.assertEqual(install.select_platform(mac), ('macos-arm64', 'macosx_11_0_arm64'))
        for change in (dict(version=[3,15,1]), dict(unicode='16.0.0'),
                       dict(implementation='PyPy'), dict(free_threaded=True), dict(libc=['musl', '1.2.5']),
                       dict(libc=['glibc', '2.16']), dict(libc=['glibc', 'unknown']),
                       dict(platform='linux-aarch64', machine='aarch64'),
                       dict(platform='win-amd64', machine='AMD64')):
            with self.subTest(change=change), self.assertRaises(ValueError):
                install.select_platform(dict(linux, **change))

    def test_changed_missing_or_extra_installed_resource_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            source, installed = [Path(directory)/part for part in ('source', 'installed')]
            for root in (source, installed):
                (root/'contracts').mkdir(parents=True)
                (root/'contracts/schema.json').write_text('{"version":1}')
                (root/'__init__.py').write_text('')
            self.assertEqual(len(ci.verify_installed(source, installed)), 2)
            (installed/'contracts/schema.json').write_text('{"version":2}')
            with self.assertRaises(RuntimeError):
                ci.verify_installed(source, installed)
            (installed/'contracts/schema.json').unlink()
            with self.assertRaises(RuntimeError):
                ci.verify_installed(source, installed)
            (installed/'contracts/schema.json').write_bytes((source/'contracts/schema.json').read_bytes())
            (installed/'extra.py').write_text('')
            with self.assertRaises(RuntimeError):
                ci.verify_installed(source, installed)

    def test_real_empty_skipped_failed_or_error_suite_cannot_pass_ci(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'tests').mkdir()
            (root/'pipeline/tests').mkdir(parents=True)
            path = root/'tests/test_example.py'
            for content in ('', 'import pytest\ndef test_case(): pytest.skip("unavailable")\n',
                            'import pytest\n@pytest.mark.skip(reason="setup")\ndef test_case(): pass\n',
                            'import unittest\nclass Example(unittest.TestCase):\n def test_case(self):\n  with self.subTest(case="skip"): self.skipTest("subtest")\n',
                            'def test_case(): assert False\n',
                            'import unittest\nclass Example(unittest.TestCase):\n def test_case(self):\n  with self.subTest(case="failure"): self.fail("subtest")\n',
                            'import pytest\n@pytest.fixture\ndef setup_case(): raise RuntimeError("setup")\ndef test_case(setup_case): pass\n',
                            'def test_case(): pass\n'):
                with self.subTest(content=content):
                    path.write_text(content)
                    code = 'import sys;from pathlib import Path;sys.path.insert(0,'+repr(str(ROOT/'scripts/v4_registry'))+');import ci;sys.exit(ci.run_pytest(Path(sys.argv[1]),Path(sys.argv[1])))'
                    result = subprocess.run([sys.executable,'-c',code,str(root)],capture_output=True,text=True)
                    summary = json.loads((root/'pytest-summary.json').read_text())
                    if content == 'def test_case(): pass\n':
                        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
                        self.assertIn('slowest 10 durations', result.stdout)
                        self.assertEqual(summary, {'collected':1,'passed':1,'failed':0,'skipped':0})
                    else:
                        self.assertNotEqual(result.returncode, 0, result.stdout+result.stderr)
