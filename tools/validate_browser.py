"""Check static and API-backed dashboards using an optional Playwright installation."""
import argparse
import asyncio
import csv
import io
import json
from pathlib import Path
import socket
import sys
import tempfile
from threading import Thread
import time
import uvicorn
from playwright.sync_api import sync_playwright

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from social_confluence.storage import Database,RawArchive,Store
from social_confluence.demo import load_demo
from social_confluence.api import create_app
from social_confluence.report import write_dashboard


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--browser-config',type=Path)
    parser.add_argument('--screenshots',type=Path)
    args=parser.parse_args()
    checks=[];errors=[];external=[]
    with tempfile.TemporaryDirectory(prefix='confluence_browser_') as temporary:
        directory=Path(temporary)
        database=directory/'app.db'
        db=Database(database)
        asyncio.run(load_demo(Store(db,RawArchive(directory/'raw'))))
        report=write_dashboard(db,directory/'demo.html');db.close()
        with socket.socket() as probe:
            probe.bind(('127.0.0.1',0));port=probe.getsockname()[1]
        base=f'http://127.0.0.1:{port}'
        server=uvicorn.Server(uvicorn.Config(create_app(str(database)),host='127.0.0.1',port=port,log_level='error'))
        thread=Thread(target=server.run,daemon=True);thread.start()
        deadline=time.monotonic()+10
        while not server.started and time.monotonic()<deadline:time.sleep(.05)
        if not server.started:raise RuntimeError('Local API did not start')
        try:
            with sync_playwright() as p:
                options=json.loads(args.browser_config.read_text()) if args.browser_config else {}
                browser=p.chromium.launch(headless=True,**options)
                page=browser.new_page(viewport={'width':1440,'height':1080},accept_downloads=True)
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.on('request',lambda r:external.append(r.url) if r.url.startswith(('https://','http://')) and not r.url.startswith(base) else None)
                for mode,url in [('static',report.as_uri()),('api',base)]:
                    page.goto(url)
                    page.wait_for_function("document.querySelector('#count-posts').textContent==='53'")
                    assert page.locator('#dataset').inner_text()=='Synthetic demo'
                    assert page.locator('#count-quarantined').inner_text()=='2'
                    if mode=='static':
                        assert page.locator('#refresh').is_disabled()
                        if args.screenshots:
                            args.screenshots.mkdir(parents=True,exist_ok=True)
                            page.screenshot(path=str(args.screenshots/'desktop.png'),full_page=True)
                    else:
                        page.locator('#refresh').click()
                        page.wait_for_function("document.querySelector('#count-posts').textContent==='53'")
                    page.locator('[data-tab=posts]').click()
                    assert page.locator('#post-rows tr').count()==10
                    page.locator('#next').click()
                    assert page.locator('#post-count').inner_text().startswith('11–20')
                    page.locator('#platform').select_option('bluesky')
                    assert all('bluesky' in text.lower() for text in page.locator('#post-rows td:first-child').all_text_contents())
                    page.locator('#search').fill('inert sample')
                    assert page.locator('#post-rows tr').count()==1
                    page.locator('#post-rows button').click()
                    assert '<img src=x' in page.locator('#detail-text').inner_text()
                    assert page.evaluate('typeof window.BAD')=='undefined'
                    assert page.locator('#detail img').count()==0
                    page.locator('[data-tab=quality]').click()
                    assert page.locator('#quarantine-rows tr').count()==2
                    page.locator('#manifest').click()
                    page.wait_for_function("!document.querySelector('#manifest-text').hidden")
                    assert json.loads(page.locator('#manifest-text').inner_text())['rows']==53
                    page.locator('[data-tab=lineage]').click()
                    assert page.locator('#batch-rows tr').count()==4
                    with page.expect_download() as download:
                        page.locator('#export').click()
                    exported=download.value
                    path=directory/(mode+'.csv');exported.save_as(path)
                    assert len(list(csv.DictReader(io.StringIO(path.read_text()))))==53
                    assert page.locator('#error').is_hidden()
                    checks.append(mode+': counts, filters, pagination, provenance, quarantine, export and inert source HTML')
                page.locator('[data-tab=overview]').click()
                page.set_viewport_size({'width':390,'height':844})
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
                if args.screenshots:page.screenshot(path=str(args.screenshots/'mobile.png'),full_page=True)
                checks.append('390px mobile layout without page overflow')
                assert errors==[],errors
                assert external==[],external
                browser.close()
        finally:
            server.should_exit=True;thread.join(timeout=10)
    result={'status':'passed','checks':checks,'javascript_errors':errors,'external_requests':external}
    (ROOT/'benchmarks/browser_validation.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))


if __name__=='__main__':main()
