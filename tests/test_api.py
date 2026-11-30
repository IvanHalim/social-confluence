import asyncio
import httpx
from social_confluence.storage import Database,RawArchive,Store
from social_confluence.demo import load_demo
from social_confluence.api import create_app
from social_confluence.report import render_dashboard


def test_serving_api_and_input_validation(tmp_path):
    path=tmp_path/'app.db';db=Database(path)
    asyncio.run(load_demo(Store(db,RawArchive(tmp_path/'raw'))));db.close()
    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(str(path))),base_url='http://test') as client:
            assert (await client.get('/health')).json()['status']=='ok'
            response=await client.get('/api/posts',params={'platform':'reddit','limit':3})
            assert response.status_code==200 and len(response.json()['posts'])==3
            assert all(p['platform']=='reddit' for p in response.json()['posts'])
            assert (await client.get('/api/posts?limit=-1')).status_code==422
            assert (await client.get('/api/posts?platform=unknown')).status_code==422
            assert (await client.get('/api/overview')).json()['counts']['posts']==53
            assert (await client.get('/api/quality')).json()['passed']
            assert (await client.get('/api/dashboard')).json()['dataset']=='Synthetic demo'
            assert (await client.get('/api/export-manifest')).json()['rows']==53
            export=await client.get('/api/export.csv')
            assert export.headers['x-export-rows']=='53'
            trace=(await client.get('/api/lineage',params={'post_key':'reddit:t3_demo2'})).json()
            assert len(trace['observations'])==2
            assert (await client.post('/api/posts',json={})).status_code==405
    asyncio.run(check())


def test_embedded_script_boundary_is_escaped():
    html=render_dashboard({'text':'</script><script>window.BAD=true</script>'})
    assert '</script><script>window.BAD=true' not in html
    assert '\\u003c/script\\u003e' in html
