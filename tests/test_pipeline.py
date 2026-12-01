import asyncio
from copy import deepcopy
from dataclasses import replace
import csv
import io
import json
import pytest
from social_confluence.models import Page,SourceSpec,utc_iso
from social_confluence.storage import Database,RawArchive,Store,StaleCheckpoint
from social_confluence.normalize import normalize_item,canonical_url,extract_links
from social_confluence.demo import demo_pages,load_demo,reddit_item,bluesky_item,FixtureConnector
from social_confluence.pipeline import collect,replay
from social_confluence.analytics import overview,quality_report,observatory_csv,serving_posts,export_files


def single(item,stamp='2026-01-20T00:00:00Z'):
    source=SourceSpec('reddit','tests')
    return Page(source,None,None,utc_iso(stamp),{'kind':'Listing','data':{'after':None,'children':[item]}})


def test_demo_counts_quality_and_idempotency(store):
    reports=asyncio.run(load_demo(store))
    assert len(reports)==4
    assert overview(store.db)['counts']==dict(posts=53,authors=16,batches=4,observations=62,quarantined=2,tombstones=1,conflicted=0)
    assert quality_report(store.db)['passed']
    assert asyncio.run(load_demo(store))==[]
    again=replay(store)
    assert all(r['already_committed'] for r in again)
    assert overview(store.db)['counts']['observations']==62


def test_crash_rolls_back_rows_and_checkpoint(store):
    page=demo_pages()[0]
    with pytest.raises(RuntimeError,match='Injected crash'):
        store.apply(page,fail_before_checkpoint=True)
    assert store.checkpoint(page.source)['revision']==0
    assert store.db.one('SELECT COUNT(*) AS n FROM posts')['n']==0
    assert store.db.one('SELECT COUNT(*) AS n FROM batches')['n']==0
    assert len(store.archive.pages())==1
    report=store.apply(page)
    assert report['inserted']==28 and store.checkpoint(page.source)['cursor']=='demo-next'


def test_checkpoint_prevents_lost_progress(store):
    first=demo_pages()[0]
    store.apply(first)
    changed=replace(first,observed_at=utc_iso('2026-01-19T00:00:00Z'))
    with pytest.raises(StaleCheckpoint):store.apply(changed,expected_revision=0)
    assert store.db.one('SELECT COUNT(*) AS n FROM batches')['n']==1
    store.fresh_scan(first.source)
    assert store.checkpoint(first.source)['cursor'] is None
    assert store.checkpoint(first.source)['revision']==2


def test_malformed_envelope_does_not_checkpoint(store):
    page=replace(demo_pages()[0],payload={'error':'rate limited'})
    with pytest.raises(ValueError):store.apply(page)
    assert store.checkpoint(page.source)['revision']==0
    assert store.archive.pages()==[]


@pytest.mark.parametrize('field', ['selftext', 'title', 'url'])
@pytest.mark.parametrize('existing', [False, True])
def test_nul_row_is_quarantined_without_blocking_valid_rows(store,field,existing):
    original=reddit_item(1)
    if existing:
        store.apply(single(original,'2026-01-19T00:00:00Z'),advance=False)
    bad=deepcopy(original)
    bad['data'][field]=('https://example.org/bad\x00value' if field=='url'
                        else bad['data'][field]+'bad\x00value')
    good=reddit_item(2)
    page=single(bad)
    page.payload['data']['children'].append(good)

    report=store.apply(page)

    assert report['quarantined']==1 and report['inserted']==1
    assert store.checkpoint(page.source)['complete']==1
    assert store.checkpoint(page.source)['revision']==1
    observations=store.db.rows('SELECT status FROM observations WHERE page_id=? ORDER BY row_number',(page.page_id,))
    assert [row['status'] for row in observations]==['quarantined','inserted']
    assert quality_report(store.db)['passed']
    posts={row['post_key']:row for row in serving_posts(store.db)}
    assert 'reddit:t3_demo2' in posts
    if existing:
        assert posts['reddit:t3_demo1']['text']==normalize_item('reddit',original,utc_iso('2026-01-19T00:00:00Z')).text
        assert posts['reddit:t3_demo1']['last_seen']==utc_iso('2026-01-19T00:00:00Z')
    else:
        assert 'reddit:t3_demo1' not in posts
    assert any(p.page_id==page.page_id for p in store.archive.pages())


def test_resume_remaining_pages(store):
    pages=[p for p in demo_pages() if p.source.platform=='reddit']
    connector=FixtureConnector(pages)
    assert len(asyncio.run(collect(store,connector,max_pages=1)))==1
    assert store.checkpoint(connector.source)['complete']==0
    assert len(asyncio.run(collect(store,connector,max_pages=1)))==1
    assert store.checkpoint(connector.source)['complete']==1


def test_newer_update_and_older_snapshot_do_not_regress(store):
    original=reddit_item(1);edited=deepcopy(original);edited['data']['selftext']='new text'
    store.apply(single(edited,'2026-01-20T00:00:00Z'),advance=False)
    old=store.apply(single(original,'2026-01-19T00:00:00Z'),advance=False)
    assert old['stale']==1
    record=serving_posts(store.db)[0]
    assert 'new text' in record['text'] and record['first_seen']==utc_iso('2026-01-19T00:00:00Z')


def test_timestamp_conflict_hidden_until_newer_observation(store):
    original=reddit_item(1);changed=deepcopy(original);changed['data']['selftext']='ambiguous'
    store.apply(single(original),advance=False)
    report=store.apply(single(changed),advance=False)
    assert report['quarantined']==1 and serving_posts(store.db)==[]
    assert overview(store.db)['counts']['conflicted']==1
    store.apply(single(original,'2026-01-21T00:00:00Z'),advance=False)
    assert len(serving_posts(store.db))==1 and overview(store.db)['counts']['conflicted']==0


def test_deleted_content_is_excluded_from_links_and_export(store):
    item=reddit_item(2);store.apply(single(item),advance=False)
    deleted=deepcopy(item);deleted['data']['selftext']='[deleted]'
    store.apply(single(deleted,'2026-01-21T00:00:00Z'),advance=False)
    assert serving_posts(store.db)==[]
    assert store.db.rows('SELECT * FROM post_links')==[]
    assert observatory_csv(store.db)[1]['rows']==0
    assert quality_report(store.db)['passed']


def test_author_deletion_does_not_imply_post_deletion():
    item=reddit_item(1);item['data']['author']='[deleted]'
    post=normalize_item('reddit',item,utc_iso('2026-01-20T00:00:00Z'))
    assert post.author_id is None and not post.is_deleted and post.text


def test_suppression_survives_new_observations_and_replay(store):
    item=reddit_item(2);store.apply(single(item),advance=False)
    store.suppress('reddit:t3_demo2')
    result=store.apply(single(item,'2026-01-22T00:00:00Z'),advance=False)
    assert result['suppressed']==1 and serving_posts(store.db)==[]
    assert quality_report(store.db)['passed']


def test_replay_matches_current_data(store,tmp_path):
    asyncio.run(load_demo(store))
    fresh=Store(Database(tmp_path/'rebuilt.db'),RawArchive(store.archive.root))
    try:
        replay(fresh)
        assert observatory_csv(fresh.db)[0]==observatory_csv(store.db)[0]
        assert overview(fresh.db)['daily']==overview(store.db)['daily']
        assert all(s['complete']==0 for s in overview(fresh.db)['sources'])
    finally:fresh.db.close()


def test_archive_corruption_is_detected(store):
    store.apply(demo_pages()[0])
    path=next(store.archive.root.glob('*.json'))
    value=json.loads(path.read_text());value['payload']['data']['children'][0]['data']['title']='tampered'
    path.write_text(json.dumps(value))
    with pytest.raises(ValueError,match='integrity'):store.archive.pages()


def test_link_canonicalization_and_missing_metrics():
    assert canonical_url('HTTPS://EXAMPLE.org:443/news?id=7&utm_source=x#section')=='https://example.org/news?id=7'
    assert canonical_url('https://example.org/news?id=7')!=canonical_url('https://example.org/news?id=8')
    item=bluesky_item(0);del item['post']['likeCount']
    post=normalize_item('bluesky',item,utc_iso('2026-01-20T00:00:00Z'))
    assert post.likes is None and post.score is None
    assert post.links==('https://example.org/library/events',)


@pytest.mark.parametrize('value',['2026-01-01T00:00:00','nonsense',None])
def test_naive_or_invalid_times_fail(value):
    with pytest.raises((ValueError,TypeError)):utc_iso(value)


def test_urls_with_credentials_rejected():
    with pytest.raises(ValueError):canonical_url('https://user:secret@example.org/path')


def test_structured_links_and_balanced_parentheses_keep_meaning():
    url='https://example.org/wiki/Foo_(bar)'
    assert extract_links('',[url])[0]==(url,)
    assert extract_links('See ('+url+').')[0]==(url,)


def test_cross_platform_ids_and_metric_meanings():
    stamp=utc_iso('2026-01-20T00:00:00Z')
    r=normalize_item('reddit',reddit_item(0),stamp)
    b=normalize_item('bluesky',bluesky_item(0),stamp)
    assert r.post_key.startswith('reddit:') and b.post_key.startswith('bluesky:')
    assert r.score==-4 and r.likes is None and b.score is None


def test_sql_filters_are_literal_and_parameterized(store):
    item=reddit_item(2,"100% complete; _ is a literal underscore")
    store.apply(single(item),advance=False)
    assert len(serving_posts(store.db,query='%'))==1
    assert serving_posts(store.db,query="' OR 1=1 --")==[]
    assert serving_posts(store.db,query='missing%')==[]


def test_exports_have_unique_ids_and_utc_typed_parquet(store,tmp_path):
    import pyarrow.parquet as pq
    asyncio.run(load_demo(store))
    report=export_files(store.db,tmp_path/'exports',parquet=True)
    rows=list(csv.DictReader(io.StringIO(observatory_csv(store.db)[0])))
    assert len(rows)==len({r['post_id'] for r in rows})==53
    assert set(rows[0])=={'post_id','account_id','timestamp','text','url'}
    assert all(r['timestamp'].endswith('Z') for r in rows)
    table=pq.read_table(tmp_path/'exports/posts.parquet')
    assert table.num_rows==53 and table.schema.field('created_at').type.tz=='UTC'
    assert observatory_csv(store.db,max_rows=10)[1]['skipped']['observatory_row_limit']==43


def test_multiple_links_do_not_multiply_posts(store):
    item=reddit_item(2,'See https://example.org/another and https://example.org/elsewhere')
    store.apply(single(item),advance=False)
    content,report=observatory_csv(store.db)
    assert report['rows']==1 and report['posts_with_multiple_links']==1
    assert len(store.db.rows('SELECT * FROM post_links'))==3
