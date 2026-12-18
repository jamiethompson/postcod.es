"""Run the immutable handover generator without changing its input bytes."""
from pathlib import Path
import subprocess
import sys

def generate_fixture(root: Path) -> Path:
    """Create root/inputs (must not exist), returning its legacy fixture lock."""
    from importlib.resources import files
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    generator = files("pipeline.v4.fixtures").joinpath("make_golden.py")
    subprocess.run([sys.executable, str(generator), str(root / "inputs")], check=True)
    legacy = root / "fixture-source-lock.json"
    (root / "inputs" / "lock.json").rename(legacy)
    return legacy
