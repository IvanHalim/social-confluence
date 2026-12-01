"""Run every notebook cell in fresh project and standalone IPython processes."""
import argparse
from contextlib import contextmanager
from importlib.abc import MetaPathFinder
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

ROOT=Path(__file__).resolve().parents[1]
NOTEBOOK=ROOT/'Build_Social_Confluence_Step_by_Step.ipynb'


@contextmanager
def without_project_package():
    """Simulate an uninstalled project while retaining notebook dependencies.

    Changing cwd alone does not hide editable or wheel installations. Block
    only the project import namespace in this fresh worker, including submodules.
    """
    package = 'social_confluence'
    if any(name == package or name.startswith(package + ".") for name in sys.modules):
        raise RuntimeError("Standalone worker already loaded the project package")

    class BlockProjectImports(MetaPathFinder):
        def find_spec(self, fullname, path=None, target=None):
            if fullname == package or fullname.startswith(package + "."):
                raise ModuleNotFoundError(
                    "Project imports are disabled for standalone notebook validation",
                    name=fullname,
                )
            return None

    blocker = BlockProjectImports()
    sys.meta_path.insert(0, blocker)
    try:
        yield
    finally:
        sys.meta_path.remove(blocker)


def worker(mode, write_outputs):
    if mode == "standalone":
        with without_project_package():
            return execute_notebook(mode, write_outputs)
    return execute_notebook(mode, write_outputs)


def execute_notebook(mode,write_outputs):
    from IPython.core.interactiveshell import InteractiveShell
    from IPython.utils.capture import capture_output
    import nbformat
    sys.path.insert(0,str(Path.cwd()))
    notebook=json.loads(NOTEBOOK.read_text())
    shell=InteractiveShell.instance()
    count=0;log=[];start=time.perf_counter()
    for index,cell in enumerate(notebook['cells']):
        if cell['cell_type']!='code':continue
        with capture_output() as captured:
            result=shell.run_cell(cell['source'],store_history=True)
        error=result.error_before_exec or result.error_in_exec
        if error:raise RuntimeError(f'Cell {index+1}: {error}\n{captured.stdout}\n{captured.stderr}')
        count+=1;cell['execution_count']=count;cell['outputs']=[]
        for name,value in [('stdout',captured.stdout),('stderr',captured.stderr)]:
            if value:
                cell['outputs'].append({'output_type':'stream','name':name,'text':value});log.append(value)
        for output in captured.outputs:
            cell['outputs'].append({'output_type':'display_data','data':output.data,'metadata':output.metadata})
    marker='Package cross-check passed' if mode=='project' else 'Standalone notebook:'
    assert marker in '\n'.join(log)
    assert shell.user_ns['summary']['counts']['posts']==53
    assert shell.user_ns['export_manifest']['rows']==53
    assert shell.user_ns['RUN_LIVE_EXAMPLE'] is False
    rendered=shell.user_ns['dashboard_path'].read_text()
    payload=re.search(r'<script type="application/json" id="bootstrap">(.*?)</script>',rendered,re.S).group(1)
    data=json.loads(payload)
    assert data['data']['counts']['posts']==53
    assert any('<img src=x' in p['text'] for p in data['data']['posts'])
    nbformat.validate(nbformat.from_dict(notebook))
    if write_outputs:NOTEBOOK.write_text(json.dumps(notebook,indent=1,ensure_ascii=False)+'\n')
    return {'mode':mode,'status':'passed','code_cells':count,
            'project_imports':'blocked' if mode=='standalone' else 'enabled',
            'explanation_cells':sum(c['cell_type']=='markdown' for c in notebook['cells']),
            'svg_outputs':sum('image/svg+xml' in o.get('data',{}) for c in notebook['cells'] for o in c.get('outputs',[])),
            'schema_validation':'passed','dashboard_json_roundtrip':'passed','live_network_calls':0,
            'seconds':round(time.perf_counter()-start,2),
            'execution':'Fresh IPython process including top-level await; Jupyter server/kernel transport not tested'}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--worker',choices=('project','standalone'),help=argparse.SUPPRESS)
    parser.add_argument('--write-outputs',action='store_true')
    args=parser.parse_args()
    if args.worker:
        print(json.dumps(worker(args.worker,args.write_outputs)));return
    records=[]
    with tempfile.TemporaryDirectory(prefix='confluence_standalone_') as tmp:
        for mode,cwd in [('project',ROOT),('standalone',Path(tmp))]:
            command=[sys.executable,str(Path(__file__).resolve()),'--worker',mode]
            if args.write_outputs and mode=='project':command.append('--write-outputs')
            result=subprocess.run(command,cwd=cwd,capture_output=True,text=True,timeout=180)
            if result.returncode:raise RuntimeError(f'{mode}\n{result.stdout}\n{result.stderr}')
            record=json.loads(result.stdout.strip().splitlines()[-1]);records.append(record)
            print(json.dumps(record),flush=True)
    (ROOT/'benchmarks/notebook_validation.json').write_text(json.dumps(records,indent=2)+'\n')


if __name__=='__main__':main()
