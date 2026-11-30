import asyncio
from datetime import datetime,timezone
import httpx
import pytest
from social_confluence.models import SourceSpec,utc_iso
from social_confluence.connectors.http import HTTPConnector,FetchError,RetryDeferred,retry_seconds
from social_confluence.demo import demo_pages


def run_request(statuses,headers=None,platform='bluesky'):
    calls=[];sleeps=[]
    fixture=demo_pages()[1 if platform=='bluesky' else 0]
    async def handler(request):
        calls.append(request)
        status=statuses[min(len(calls)-1,len(statuses)-1)]
        return httpx.Response(status,json=fixture.payload if status==200 else {'error':'retry'},headers=headers)
    async def sleep(seconds):sleeps.append(seconds)
    async def work():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            connector=HTTPConnector(fixture.source,client,token='test-secret',user_agent='test-app',sleep=sleep,
                                    clock=lambda:fixture.observed_at)
            return await connector.fetch()
    return work,calls,sleeps


def test_retry_after_then_success():
    work,calls,sleeps=run_request([429,503,200],{'Retry-After':'2'})
    assert asyncio.run(work()).next_cursor=='demo-next'
    assert sleeps==[2,2] and len(calls)==3


def test_retry_after_is_not_shortened():
    work,calls,sleeps=run_request([429],{'Retry-After':'120'})
    with pytest.raises(RetryDeferred):asyncio.run(work())
    assert len(calls)==1 and sleeps==[]


@pytest.mark.parametrize('status',[401,403,404])
def test_auth_or_missing_source_is_not_retried(status):
    work,calls,sleeps=run_request([status])
    with pytest.raises(FetchError,match=f'HTTP {status}'):asyncio.run(work())
    assert len(calls)==1 and sleeps==[]


def test_retry_exhaustion_is_bounded():
    work,calls,sleeps=run_request([503])
    with pytest.raises(FetchError,match='exhausted'):asyncio.run(work())
    assert len(calls)==4 and len(sleeps)==3


def test_reddit_oauth_and_cursor_request():
    source=SourceSpec('reddit','python')
    connector=HTTPConnector(source,token='private-test-token',user_agent='linux:social-confluence:0.1 (by /u/test)')
    url,params,headers=connector.request('t3_after')
    assert url=='https://oauth.reddit.com/r/python/new' and params['after']=='t3_after'
    assert headers['Authorization']=='Bearer private-test-token'
    work,calls,sleeps=run_request([200],platform='reddit')
    page=asyncio.run(work())
    assert 'test-secret' not in str(page.to_dict())


def test_reddit_credentials_required(monkeypatch):
    monkeypatch.delenv('REDDIT_ACCESS_TOKEN',raising=False)
    monkeypatch.delenv('REDDIT_USER_AGENT',raising=False)
    with pytest.raises(ValueError,match='requires'):HTTPConnector(SourceSpec('reddit','python'))


def test_bluesky_never_sends_reddit_token():
    connector=HTTPConnector(SourceSpec('bluesky','bsky.app'),token='secret')
    url,params,headers=connector.request('next')
    assert 'Authorization' not in headers and params['cursor']=='next'
    assert params['actor']=='bsky.app'


def test_http_date_retry():
    import random
    assert retry_seconds({'retry-after':'Thu, 01 Jan 2026 00:00:05 GMT'},0,random.Random(0),
                         datetime(2026,1,1,tzinfo=timezone.utc))==5


def test_malformed_success_and_repeated_cursor_are_errors():
    async def run(payload):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request:httpx.Response(200,json=payload))) as client:
            return await HTTPConnector(SourceSpec('bluesky','bsky.app'),client).fetch('same')
    for payload in ({'error':'not-a-feed'},{'feed':[],'cursor':'same'}):
        with pytest.raises(FetchError,match='Malformed'):asyncio.run(run(payload))
