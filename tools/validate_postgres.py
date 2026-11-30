"""Run the same tests against a disposable real PostgreSQL server over loopback TCP."""
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

ROOT=Path(__file__).resolve().parents[1]


def main():
    spec=importlib.util.find_spec('pgserver')
    if spec is None:raise SystemExit('Install optional developer package: python -m pip install pgserver')
    binary=Path(spec.submodule_search_locations[0])/'pginstall/bin'
    with tempfile.TemporaryDirectory(prefix='sc_pg_') as directory:
        data=Path(directory)/'db'
        subprocess.run([str(binary/'initdb'),'-D',str(data),'-A','trust','--no-locale','--encoding=UTF8'],
                       check=True,capture_output=True,text=True)
        with socket.socket() as probe:
            probe.bind(('127.0.0.1',0));port=probe.getsockname()[1]
        # Avoid Unix sockets so this test also works in TCP-only execution environments.
        options=f"-h 127.0.0.1 -p {port} -c unix_socket_directories=''"
        subprocess.run([str(binary/'pg_ctl'),'-D',str(data),'-l',str(Path(directory)/'server.log'),
                        '-o',options,'-w','start'],check=True,capture_output=True,text=True)
        try:
            import getpass
            from urllib.parse import quote
            dsn=f'postgresql://{quote(getpass.getuser())}@127.0.0.1:{port}/postgres'
            env=dict(os.environ,TEST_POSTGRES_DSN=dsn,PYTEST_DISABLE_PLUGIN_AUTOLOAD='1')
            xml=Path(directory)/'results.xml'
            result=subprocess.run([sys.executable,'-m','pytest','-q',f'--junitxml={xml}'],cwd=ROOT,env=env,capture_output=True,text=True)
            print(result.stdout)
            if result.returncode:raise RuntimeError(result.stderr or 'PostgreSQL tests failed')
            suite=ET.parse(xml).getroot().find('testsuite')
            import psycopg
            with psycopg.connect(dsn) as connection:version=connection.execute('select version()').fetchone()[0]
            report={'status':'passed','postgres_version':version,'tests':int(suite.attrib['tests']),
                    'failures':int(suite.attrib['failures']),'errors':int(suite.attrib['errors']),
                    'seconds':float(suite.attrib['time']),'coverage':'SQLite + real PostgreSQL stores; connectors use mocked HTTP'}
            (ROOT/'benchmarks/postgres_validation.json').write_text(json.dumps(report,indent=2)+'\n')
            print(json.dumps(report,indent=2))
        finally:
            subprocess.run([str(binary/'pg_ctl'),'-D',str(data),'-m','fast','-w','stop'],check=True,capture_output=True)


if __name__=='__main__':main()
