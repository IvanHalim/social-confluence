"""Regression coverage for installed-package standalone notebook isolation."""
import subprocess
import sys
from pathlib import Path


def test_standalone_worker_blocks_importable_project(tmp_path):
    root = Path(__file__).resolve().parents[1]
    script = r"""
import importlib
import importlib.util
import sys
from pathlib import Path

root = Path(sys.argv[1])
# Emulate an editable installation even when pytest was run without pip install.
sys.path.insert(0, str(root))
assert importlib.util.find_spec('social_confluence') is not None
spec = importlib.util.spec_from_file_location('notebook_validator', root / 'tools/validate_notebook.py')
validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validator)
def check_isolation(mode, write_outputs):
    assert mode == 'standalone'
    import pydantic
    for name in ('social_confluence', 'social_confluence' + '.models'):
        try:
            importlib.import_module(name)
        except ModuleNotFoundError as error:
            assert error.name == 'social_confluence' or error.name.startswith('social_confluence' + '.')
        else:
            raise AssertionError('Standalone worker imported the project')
    return 'isolated'
validator.execute_notebook = check_isolation
assert validator.worker('standalone', False) == 'isolated'
validator.execute_notebook = lambda mode, write_outputs: importlib.import_module('social_confluence')
assert validator.worker('project', False) is not None
"""
    result = subprocess.run([sys.executable, '-c', script, str(root)], cwd=tmp_path,
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
