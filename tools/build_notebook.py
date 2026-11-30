"""Build the self-contained lesson from the exact definitions used by the application."""
import ast
import json
from pathlib import Path
import textwrap

ROOT=Path(__file__).resolve().parents[1]
cells=[]


def md(text):
    cells.append({'cell_type':'markdown','id':f'lesson-{len(cells):03}','metadata':{},
                  'source':textwrap.dedent(text).strip()+'\n'})


def code(text):
    cells.append({'cell_type':'code','id':f'code-{len(cells):03}','metadata':{},'execution_count':None,
                  'outputs':[],'source':textwrap.dedent(text).strip()+'\n'})


def source(module,*names):
    text=(ROOT/'social_confluence'/f'{module}.py').read_text()
    lines=text.splitlines();found={}
    for node in ast.parse(text).body:
        if isinstance(node,(ast.ClassDef,ast.FunctionDef,ast.AsyncFunctionDef)):
            start=min([node.lineno]+[d.lineno for d in node.decorator_list])
            found[node.name]='\n'.join(lines[start-1:node.end_lineno])
        elif isinstance(node,ast.Assign):
            for target in node.targets:
                if isinstance(target,ast.Name):found[target.id]=ast.get_source_segment(text,node)
    return '\n\n'.join(found[name] for name in names)


md('''
# Build Social Confluence, step by step
### A data engineering pipeline upstream of Influence Observatory

**The problem:** different platforms return different JSON, clocks, identifiers and metrics.
Requests can fail; pages overlap; posts change; malformed rows arrive; a restarted job can
accidentally duplicate everything. We will build a system that makes those cases visible and recoverable.

This notebook defines the **actual implementation inline**: source contracts, normalization,
raw archives, SQL tables, atomic page commits, checkpoints, retry logic, replay, quality checks,
analytics and exports. It ends with a working interactive dashboard. You can run it independently
of the companion source folder.

The first version collects Reddit submissions and Bluesky author feeds in bounded batches.
The application supports PostgreSQL; this notebook uses SQLite so you can learn without
starting a database server. Both use the same reconciliation and transaction code.
Kafka, Airflow, dbt, ClickHouse, Mastodon and AWS are later roadmap stages, not running services
hidden behind this demo.

**Default data:** entirely fictional community-library and science posts, shaped like API responses.
The default notebook makes **no live API calls** and needs **no credentials**. It deliberately
includes duplicates, edits, a deletion, late data, malformed timestamps and inert HTML-like text.
These are engineering fixtures, not evidence about any real influence campaign.

**Route:** raw API shapes → canonical model → normalization → archive → SQL store → checkpointed
collection → failure recovery → replay → quality → analytical views → Observatory export → dashboard.
''')
md('''
## 1. Set up a reproducible local workspace

Use Python 3.10 or later. For the full project, follow the README and install `.[learn,dev,parquet]`.
For this standalone notebook:

```bash
python -m pip install "httpx[socks]" "pydantic>=2.7,<3" matplotlib pyarrow notebook
python -m notebook Build_Social_Confluence_Step_by_Step.ipynb
```

Choose the correct Python kernel, then **Restart Kernel and Run All**. Each execution creates
a new run folder under `notebook_output/social_confluence/`; it does not delete earlier work.
We use top-level `await` for asynchronous operations because Jupyter already has an event loop.
In the CLI, the same coroutine is called with `asyncio.run`.
''')
code('''
from collections import Counter
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, asdict, replace
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
import asyncio
import csv
import hashlib
import html
import io
import json
import os
import random
import re
import sqlite3
import tempfile
import httpx
import pydantic
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
import matplotlib.pyplot as plt
from IPython.display import display, HTML, SVG

BASE = Path('notebook_output/social_confluence')
BASE.mkdir(parents=True, exist_ok=True)
OUTPUT = Path(tempfile.mkdtemp(prefix='run_', dir=BASE))
print('Pydantic:', pydantic.__version__, '| SQLite:', sqlite3.sqlite_version)
print('This run:', OUTPUT.resolve())
''')
md('''
## 2. Define time, identity and page boundaries

A source is a platform, target and page size. Its stable configuration hash keeps checkpoints
from being accidentally reused for a different target or pagination configuration.

A `Page` records the cursor used to fetch it, the next cursor, the observed timestamp and the
response body. It contains no HTTP authorization headers. A content hash identifies its exact
bytes. A repeated cursor is rejected instead of producing an infinite loop.

**Two clocks matter:** `created_at` describes when a post was published; `observed_at` describes
when we fetched a snapshot. We normalize timestamps to fixed-precision UTC strings so comparisons
behave consistently in SQLite and PostgreSQL. Missing timezones are rejected, not guessed.
''')
code(source('models','canonical_json','digest','utc_iso','now_utc','SourceSpec','Page'))
code('''
assert utc_iso('2026-01-12T16:00:00+07:00') == '2026-01-12T09:00:00.000000Z'
try:
    utc_iso('2026-01-12T09:00:00')
except ValueError as error:
    print('Expected rejection:', error)
print(SourceSpec('reddit', 'confluence_demo').source_id)
''')
md('''
## 3. Agree on a canonical post schema

Pydantic enforces field types, identifier limits and metric constraints. `strict=True` prevents
quiet conversions such as a string pretending to be a numeric metric. Unknown metrics remain
`None`; missing is not zero. Reddit's signed score is distinct from Bluesky's like count.

Post and author keys are platform-qualified. We never infer that a Reddit and Bluesky account
belong to the same person. A deletion is a tombstone with no served text, links or author.
The content hash excludes observation time so unchanged snapshots can be recognized.
''')
code(source('models','CanonicalPost'))
md('''
## 4. Look at both raw response shapes

Reddit's listing wraps submissions in `data.children`; a submission has a `t3_` fullname.
Bluesky's author feed wraps each original post in `feed[].post`; the stable post identity is
an AT URI containing its author DID and record key.

The generators below produce small synthetic records in those shapes. Their example.org
destinations and demo accounts are fictional. The fixture facet byte indexes are placeholders;
this collector reads structured link URIs rather than rendering rich-text offsets.
''')
code(source('demo','reddit_item','bluesky_item','demo_pages'))
code('''
pages = demo_pages()
print('Reddit submission fields:', sorted(pages[0].payload['data']['children'][0]['data']))
print('Bluesky post fields:', sorted(pages[1].payload['feed'][0]['post']))
print('Fixture pages:', len(pages))
''')
md('''
## 5. Normalize links without destroying meaning

Tracking parameters and fragments often make the same shared URL look different. We remove
common tracking keys and normalize host names, but retain content-bearing query parameters.
`?id=7` and `?id=8` are different resources. We do not fetch links or resolve redirects.

Structured links are preferable to extracting URLs from prose. The small text fallback trims
common trailing punctuation; it is not a universal URL parser. Invalid links are dropped with
a quality flag. These URL conventions match the existing Influence Observatory project.
''')
code(source('normalize','canonical_url','extract_links'))
code('''
tracked = 'https://EXAMPLE.org:443/library/events?utm_source=demo&id=7#agenda'
print(canonical_url(tracked))
assert canonical_url(tracked) == 'https://example.org/library/events?id=7'
assert canonical_url('https://example.org/?id=7') != canonical_url('https://example.org/?id=8')
''')
md('''
## 6. Normalize posts and validate whole response envelopes

A malformed **row** should enter quarantine while the rest of its page progresses. A malformed
**envelope** cannot safely tell us what was returned or where pagination goes, so it fails
the whole page before a checkpoint advances.

Reddit `[deleted]` or `[removed]` content becomes a tombstone. A missing/deleted author by itself
does not prove that the post was deleted. Bluesky feed reposts can expose someone else's original
post; we retain the original author's identity and flag that observation instead of inventing
a new repost action. An absent item in a later feed is not proof of deletion.
''')
code(source('normalize','page_items','normalize_reddit','normalize_bluesky','normalize_item'))
code('''
reddit_post = normalize_item('reddit', page_items(pages[0])[0], pages[0].observed_at)
bluesky_post = normalize_item('bluesky', page_items(pages[1])[0], pages[1].observed_at)
print('Reddit:', reddit_post.post_key, '| score:', reddit_post.score, '| likes:', reddit_post.likes)
print('Bluesky:', bluesky_post.post_key, '| score:', bluesky_post.score, '| likes:', bluesky_post.likes)
assert reddit_post.links == bluesky_post.links == ('https://example.org/library/events',)
assert reddit_post.author_key != bluesky_post.author_key
''')
md('''
## 7. Archive raw pages before transforming them

Raw pages are the replay source. Each filename is the SHA-256 hash of its canonical envelope.
A temporary file is flushed before an atomic rename. Rewriting an identical page does not
produce another file. A read recomputes the hash to detect changed bytes.

The file write happens before the database transaction. A crash may therefore leave an
**uncommitted raw file**, but it cannot advance the database cursor without committing the rows.
Replay can recover that page. Raw archives are not an erasure system: old content remains until
a separately designed retention/erasure policy removes it.
''')
code(source('storage','RawArchive'))
code('''
archive = RawArchive(OUTPUT / 'raw')
name = archive.write(pages[0])
assert archive.write(pages[0]) == name
assert len(archive.pages()) == 1
print('Archived:', name)
''')
md('''
## 8. Design the SQL store

The tables separate concerns:

| Table | Responsibility |
| --- | --- |
| `sources` | Source configuration, cursor, completion flag and revision |
| `batches` | Committed raw pages and outcome counts |
| `posts` | Current canonical state, timestamps and last changed-page reference |
| `post_links` | Every canonical link, without multiplying posts |
| `observations` | One receipt per raw page row, with its processing outcome |
| `quarantine` | Validation reason linked to the original raw record |
| `suppressions` | Keys excluded from serving and future replay |

The daily and shared-link SQL views derive current results from canonical rows. They do not
increment counters on every retry. This avoids counting the same post twice.
''')
code(source('storage','SCHEMA'))
md('''
## 9. Use the same transaction boundary on both databases

SQLite uses `BEGIN IMMEDIATE`; PostgreSQL uses a transaction-scoped advisory lock. This first
version deliberately serializes writers, including overlapping sources that contain the same
post. It is an understandable correctness baseline, not a high-throughput distributed writer.

Parameterized SQL keeps values separate from statements. PostgreSQL uses `%s` placeholders;
SQLite uses `?`. The adapter only rewrites our internal SQL templates. A future scalable writer
would replace the global lock with tested partitioning or finer-grained concurrency control.
''')
code(source('storage','Database','StaleCheckpoint','validation_reason'))
code('''
db = Database(OUTPUT / 'confluence.db')
print('Schema version:', db.one('SELECT version FROM schema_info')['version'])
print('Initial rows:', db.one('SELECT COUNT(*) AS n FROM posts')['n'])
''')
md('''
## 10. Reconcile snapshots and commit pages atomically

Read `reconcile` first. New keys are inserted; newer changed observations update the current
record; unchanged snapshots only advance `last_seen`; older snapshots cannot overwrite current
content. `first_seen` records the earliest observation in the available archive.

Two different snapshots at the same observation time are ambiguous. The incoming row enters
quarantine and the key is hidden from serving until a newer observation resolves it. We do not
silently choose an arbitrary winner.

Then read `apply`: archive → transaction → checkpoint revision check → row normalization →
canonical writes and quarantine receipts → checkpoint update → commit. Any infrastructure error
rolls the page transaction back. The `fail_before_checkpoint` argument is an intentional test hook.

This gives **idempotent database effects under repeated delivery**, not a claim of end-to-end
exactly-once collection. Platforms can still omit posts or change a feed between requests.
''')
code(source('storage','Store'))
code('''
store = Store(db, archive)
first_report = store.apply(pages[0])
print(first_report)
assert first_report['inserted'] == 28
assert first_report['unchanged'] == 1
assert first_report['quarantined'] == 1
assert store.checkpoint(pages[0].source)['cursor'] == 'demo-next'
''')
md('''
## 11. Make pagination resumable

The collector reads the last committed cursor, fetches one page and passes the expected
checkpoint revision into the transaction. If another writer or fresh scan changes the source,
the stale request is rejected. A second job cannot silently overwrite newer progress.

`max_pages` bounds work. A finished sequence returns no more work until a fresh head scan is
requested. Starting a fresh scan preserves existing posts and re-observes overlaps safely.
Opaque cursors may expire; a fresh scan is the explicit recovery path, not an automatic claim
that every historical post was collected.
''')
code(source('pipeline','collect','replay'))
code(source('demo','FixtureConnector','load_demo'))
code('''
remaining_reports = await load_demo(store)
print('Additional pages committed:', len(remaining_reports))
assert len(remaining_reports) == 3  # The first Reddit page was committed in the previous cell.
assert await load_demo(store) == []
print('A repeated completed collection did no additional work.')
''')
md('''
## 12. Prove that a crash does not lose or duplicate data

Use a separate database to interrupt a page after its rows have been processed but before the
checkpoint commits. We should find a raw archive file, zero canonical rows and the original
checkpoint. Retrying the same page should then succeed once.

This is a more useful test than checking whether a happy-path function returned a dictionary.
''')
code('''
crash_db = Database(OUTPUT / 'crash_test.db')
crash_store = Store(crash_db, RawArchive(OUTPUT / 'crash_raw'))
try:
    crash_store.apply(pages[0], fail_before_checkpoint=True)
except RuntimeError as error:
    print('Expected failure:', error)
assert crash_db.one('SELECT COUNT(*) AS n FROM posts')['n'] == 0
assert crash_store.checkpoint(pages[0].source)['revision'] == 0
assert len(crash_store.archive.pages()) == 1
retry_report = crash_store.apply(pages[0])
assert retry_report['inserted'] == 28
assert crash_store.apply(pages[0])['already_committed']
crash_db.close()
print('Rollback and retry behaved correctly.')
''')
md('''
## 13. Connect to official APIs with bounded retries

The real connector below uses read-only Reddit OAuth and Bluesky public author-feed endpoints.
It retries transport failures, HTTP 429 and selected 5xx errors. Authentication failures and
missing resources fail immediately. `Retry-After` can be seconds or an HTTP date.

If a server requests a delay longer than our local wait budget, the connector stops and asks
the caller to retry later. It does not shorten the server's requested delay. Error messages
omit authorization headers and response bodies; credentials never enter the archive.

The following test uses `httpx.MockTransport` and an injected sleeper, so no request leaves
your computer and no real delay is needed.
''')
code(source('connectors/http','FetchError','RetryDeferred','retry_seconds','HTTPConnector'))
code('''
requests_seen, delays = [], []
async def mock_handler(request):
    requests_seen.append(str(request.url))
    if len(requests_seen) == 1:
        return httpx.Response(429, headers={'Retry-After': '2'}, json={'error': 'slow down'})
    return httpx.Response(200, json=pages[1].payload)

async def simulated_sleep(seconds):
    delays.append(seconds)

async with httpx.AsyncClient(transport=httpx.MockTransport(mock_handler)) as client:
    connector = HTTPConnector(pages[1].source, client=client, sleep=simulated_sleep,
                              clock=lambda: pages[1].observed_at)
    fetched = await connector.fetch()
assert len(requests_seen) == 2 and delays == [2]
assert fetched.next_cursor == 'demo-next'
print('429 → wait 2s (simulated) → successful page. No live request was made.')
''')
md('''
## 14. Keep live collection an explicit experiment

For Bluesky, replace the actor below with a public account you intend to study. A tiny author
feed request is not a firehose or a representative sample of the platform. The public endpoint's
availability and returned fields can change.

Reddit requires approved API access, an OAuth token and a descriptive User-Agent. Set
`REDDIT_ACCESS_TOKEN` and `REDDIT_USER_AGENT` in your environment; never paste tokens into saved
notebook cells. The project does not register applications or obtain consent on your behalf.
See the [Reddit Data API guidance](https://support.reddithelp.com/hc/en-us/articles/16160319875092-Reddit-Data-API-Wiki)
and [Responsible Builder Policy](https://support.reddithelp.com/hc/en-us/articles/42728983564564-Responsible-Builder-Policy).
''')
code('''
RUN_LIVE_EXAMPLE = False
if RUN_LIVE_EXAMPLE:
    live_db = Database(OUTPUT / 'live.db')
    live_store = Store(live_db, RawArchive(OUTPUT / 'live_raw'))
    try:
        live_source = SourceSpec('bluesky', 'bsky.app', page_size=2)
        print(await collect(live_store, HTTPConnector(live_source), max_pages=1))
    finally:
        live_db.close()
else:
    print('Live collection disabled. All default results remain synthetic.')
''')
md('''
## 15. Query canonical data and check invariants

Serving excludes deleted and conflicted keys. Search values are bound as parameters; wildcard
characters are escaped so a literal `%` does not become a request for everything.

Quality checks verify relationships that must hold: no orphan links, no served content on a
tombstone, no links attached to deleted posts and no missing quarantine receipts. Expected bad
input can be quarantined while these database invariants still pass.
''')
code(source('analytics','serving_posts','overview','quality_report'))
code('''
summary = overview(db)
quality = quality_report(db)
print(json.dumps(summary['counts'], indent=2))
print(json.dumps(quality, indent=2))
assert summary['counts']['posts'] == 53
assert summary['counts']['observations'] == 62
assert summary['counts']['quarantined'] == 2
assert quality['passed']
''')
md('''
## 16. Inspect the review queue and a changed post

Quarantine stores an event reference and a sanitized reason. To inspect raw data, resolve the
event's page hash and zero-based row number in the archive. The dashboard does not execute or
render source text as HTML.

Current content points to its last changed page; the observation table retains all receipts,
including repeated snapshots. This is the basis for tracing a result back to collection.
''')
code('''
review = db.rows("""SELECT q.reason, o.page_id, o.row_number FROM quarantine q
                    JOIN observations o ON q.event_id=o.event_id ORDER BY o.event_id""")
for row in review:
    print(row['reason'], '| raw page:', row['page_id'][:12], '| row:', row['row_number'])
trace = db.rows("""SELECT o.status, b.observed_at, o.page_id FROM observations o
                   JOIN batches b ON o.page_id=b.page_id WHERE o.post_key=?
                   ORDER BY b.observed_at""", ('reddit:t3_demo2',))
print('Edited-post trace:', [(r['status'], r['observed_at']) for r in trace])
assert [r['status'] for r in trace] == ['inserted', 'updated']
''')
md('''
## 17. See event time and ingestion outcomes

The late-arriving fixture was created in December but observed in January. Because the daily
view groups canonical `created_at`, its post belongs to December. No special counter repair
is needed. For larger workloads, materialized aggregates would need explicit late-data handling.

Observation outcomes and unique-post counts answer different questions. The outcome chart
counts processing receipts; the daily chart counts active posts.
''')
code('''
def show_figure(fig, filename):
    output = io.StringIO()
    fig.savefig(output, format='svg', bbox_inches='tight')
    (OUTPUT / filename).write_text(output.getvalue())
    display(SVG(output.getvalue()))
    plt.close(fig)

days = sorted({row['day'] for row in summary['daily']})
fig, axes = plt.subplots(1, 2, figsize=(11, 3.3))
bottom = [0] * len(days)
for platform, color in [('reddit', '#157f83'), ('bluesky', '#4269ad')]:
    values = [sum(r['posts'] for r in summary['daily'] if r['day']==day and r['platform']==platform) for day in days]
    axes[0].bar(days, values, bottom=bottom, label=platform, color=color)
    bottom = [a+b for a,b in zip(bottom, values)]
axes[0].set(title='Canonical posts by creation date (UTC)', ylabel='Posts')
axes[0].tick_params(axis='x', labelrotation=35)
axes[0].legend()
axes[1].barh([r['status'] for r in summary['outcomes']], [r['count'] for r in summary['outcomes']], color='#157f83')
axes[1].set(title='Raw observation outcomes', xlabel='Records')
show_figure(fig, '01_pipeline_results.svg')
assert any(row['day']=='2025-12-20' for row in summary['daily'])
''')
md('''
## 18. Replay the archive into a fresh database

Replay uses the recorded observation times rather than pretending old bytes were fetched now.
That prevents older observations from replacing newer content. It rebuilds current data without
advancing API checkpoints, since an archived cursor may no longer be valid at the source.

We will compare current analytical results before and after replay, then replay again. The
second pass should have no additional effects. Suppression policy is stored separately in the
database; carry it across when rebuilding a production dataset. Raw archives alone do not
reconstruct manual suppression decisions.
''')
code('''
rebuilt_db = Database(OUTPUT / 'rebuilt.db')
rebuilt_store = Store(rebuilt_db, archive)
replay_reports = replay(rebuilt_store)
assert overview(rebuilt_db)['daily'] == overview(db)['daily']
assert overview(rebuilt_db)['counts'] == overview(db)['counts']
assert all(result['already_committed'] for result in replay(rebuilt_store))
print('Rebuilt', len(replay_reports), 'pages; canonical results match; repeated replay is idempotent.')
''')
md('''
## 19. Export for Influence Observatory without inflating activity

The current Observatory imports `post_id, account_id, timestamp, text, url`. It accepts one URL
per post, so the export chooses the lexicographically first canonical URL. It does **not** create
one row per link, which would multiply post counts. Every link remains in the SQL store and the
optional Parquet output.

Rows with missing authors or incompatible lengths are skipped with counts in an export manifest.
The default export caps at the Observatory's 10,000-row teaching limit and reports exclusions.
Long identifiers are deterministically hashed. No identity is joined across platforms.
An empty export contains only the header; Observatory requires at least one analyzable post.
''')
code(source('analytics','export_id','observatory_csv','export_files'))
code('''
csv_text, export_manifest = observatory_csv(db)
assert csv_text == observatory_csv(rebuilt_db)[0]
export_files(db, OUTPUT / 'exports')
rows = list(csv.DictReader(io.StringIO(csv_text)))
assert len(rows) == len({r['post_id'] for r in rows}) == 53
assert set(rows[0]) == {'post_id', 'account_id', 'timestamp', 'text', 'url'}
print(json.dumps(export_manifest, indent=2))
print('Import this file into Influence Observatory:', OUTPUT / 'exports/observatory_posts.csv')
''')
md('''
## 20. Add a typed Parquet handoff

CSV is convenient for the existing application. Parquet preserves typed UTC timestamps,
nullable metrics and lists of links, and is a better handoff for analytical tools. This is a
single-file export, not the Kafka/MinIO lake planned for the next roadmap phase.

If PyArrow is installed, the next cell writes and reads the file, checking both row count and
timezone type. Missing metrics are preserved as nulls rather than silently becoming zero.
''')
code('''
try:
    import pyarrow.parquet as pq
except ImportError:
    print('Optional Parquet step skipped. Install pyarrow to run it.')
else:
    export_files(db, OUTPUT / 'exports', parquet=True)
    parquet_table = pq.read_table(OUTPUT / 'exports/posts.parquet')
    assert parquet_table.num_rows == 53
    assert parquet_table.schema.field('created_at').type.tz == 'UTC'
    print(parquet_table.schema)
''')
md('''
## 21. Understand suppression and the limits of deletion handling

Suppressing a key removes it from serving and exports and prevents later observations from
reintroducing it in this database. Here we demonstrate it in the rebuilt database, leaving the
main demo unchanged.

**Suppression is not erasure.** Raw archives still contain older content. Rebuilding a separate
database requires copying the suppression policy before replay. The batch APIs used here do not
provide a complete deletion stream; production retention, hard erasure, deletion reconciliation
and legal access requirements need their own design.
''')
code('''
rebuilt_store.suppress('reddit:t3_demo2')
assert overview(rebuilt_db)['counts']['posts'] == 52
assert quality_report(rebuilt_db)['passed']
assert not any(p['post_key']=='reddit:t3_demo2' for p in serving_posts(rebuilt_db))
print('One key suppressed; original raw archive still has', len(archive.pages()), 'pages.')
rebuilt_db.close()
''')
md('''
## 22. Develop a dashboard from the data contract

`dashboard_data` assembles counts, daily activity, shared links, source cursors, the review queue
and lineage. The view limits how many records it embeds; the API supports paginated post queries.
This keeps the browser view useful without pretending that a sample is the entire database.

The next cell contains the companion application's actual HTML/CSS/JavaScript template. This
is presentation code; the transformation logic is already defined above. Source text is assigned
with `textContent`, and the embedded JSON escapes angle brackets so a post cannot close its
script container. The test suite checks that boundary.
''')
code(source('report','dashboard_data'))
template=(ROOT/'social_confluence/web/index.html').read_text()
code('app_template = r"""\n'+template+'\n"""')
code('''
def notebook_dashboard(data, csv_text, manifest):
    payload = json.dumps({'data': data, 'csv': csv_text, 'export_manifest': manifest}, ensure_ascii=False)
    payload = payload.replace('<', '\\\\u003c').replace('>', '\\\\u003e').replace('&', '\\\\u0026')
    return app_template.replace('__BOOTSTRAP__', payload)

dashboard = notebook_dashboard(dashboard_data(db), csv_text, export_manifest)
dashboard_path = OUTPUT / 'Social_Confluence_Notebook.html'
dashboard_path.write_text(dashboard, encoding='utf-8')
assert '</script><script>window.BAD' not in notebook_dashboard(
    {'text': '</script><script>window.BAD=true</script>'}, '', {})
display(HTML('<iframe title="Social Confluence notebook dashboard" width="100%" height="720" '
             'style="border:1px solid #dce5e2;border-radius:12px" srcdoc="' + html.escape(dashboard, quote=True) + '"></iframe>'))
print('Standalone dashboard:', dashboard_path)
''')
md('''
Open the saved HTML file in a browser for the full-size dashboard. Try the post search, platform
filter, record inspection, quality queue and CSV export. The static dashboard makes no network
requests. It labels the dataset synthetic, so these fixtures cannot be mistaken for collected
social-media evidence.

For the live database-backed interface, run `python -m social_confluence serve` from the extracted
project and open `http://127.0.0.1:8766`. Its read-only FastAPI endpoints also expose health, posts,
lineage, quality and exports, with interactive documentation at `/docs`.
''')
md('''
## 23. Cross-check the standalone lesson

When this notebook is run inside the companion project, compare a normalized record to the
packaged implementation. Standalone execution simply skips that import; all pipeline definitions
used above were created in this notebook.

The source tests run the storage contract on SQLite and PostgreSQL, check retries with mocked
HTTP, and verify rollback, replay, timestamp conflicts, suppression, exports and serving routes.
Those tests are separate from live platform access checks.
''')
code('''
try:
    from social_confluence.normalize import normalize_item as packaged_normalize
except ModuleNotFoundError:
    print('Standalone notebook: all pipeline definitions were built here.')
else:
    packaged = packaged_normalize('reddit', page_items(pages[0])[0], pages[0].observed_at)
    assert packaged.model_dump() == reddit_post.model_dump()
    print('Package cross-check passed: normalization matches the source implementation.')
(OUTPUT / 'run_summary.json').write_text(json.dumps({'counts': summary['counts'], 'quality': quality,
                                                    'export': export_manifest}, indent=2) + '\\n')
db.close()
print('Run complete. Files remain in:', OUTPUT.resolve())
''')
md('''
## 24. Experiments and extensions

1. Change a fixture's timezone or replace a numeric metric with a string. Predict which record
   will enter quarantine, then rerun and check its reason.
2. Change `max_pages` to 1, stop collection, and resume. Observe the checkpoint revision and
   verify that no record disappears or duplicates.
3. Deliver an older snapshot after a newer one. Verify that `last_seen` and current content
   do not regress. Remember that observation order is not an authoritative platform edit history.
4. Add another structured link to a post. Check the link table, Parquet list and one-row CSV export.
5. Replace SQLite with PostgreSQL using the README's Docker Compose setup. The same tests should
   pass before changing concurrency controls or batching strategies.

### The next roadmap stages

- **v0.2:** Kafka streaming, MinIO/object storage, partitioned Parquet and durable replay design.
- **v0.3:** Airflow scheduling, dbt transformations, ClickHouse and larger-scale quality checks.
- **v0.4:** operational monitoring, more fault-tolerance work and a Mastodon adapter.
- **v0.5:** richer Influence Observatory integration, particularly all-link observations and provenance.
- **v0.6:** cloud deployment and Terraform.

The read-only serving API, basic quality invariants, raw replay and CSV bridge have been brought
forward into this first version so the complete learning workflow is usable now. This does not
mean the later distributed infrastructure is implemented.

### References

- [Reddit API reference](https://www.reddit.com/dev/api/) and
  [Data API guidance](https://support.reddithelp.com/hc/en-us/articles/16160319875092-Reddit-Data-API-Wiki).
- [Bluesky author-feed reference](https://docs.bsky.app/docs/api/app-bsky-feed-get-author-feed).
- [PostgreSQL INSERT / ON CONFLICT](https://www.postgresql.org/docs/16/sql-insert.html).
- [Pydantic validators](https://docs.pydantic.dev/latest/concepts/validators/).

The data model, fixtures and application are an original educational implementation. Synthetic
fixture success demonstrates pipeline behavior, not source completeness, campaign detection
accuracy, or compliance with every platform's access and retention requirements.
''')

notebook={'cells':cells,'metadata':{'kernelspec':{'display_name':'Python 3 (ipykernel)','language':'python','name':'python3'},
          'language_info':{'name':'python','version':'3.10'},'social_confluence':{'version':'0.1.0','self_contained':True}},
          'nbformat':4,'nbformat_minor':5}
(ROOT/'Build_Social_Confluence_Step_by_Step.ipynb').write_text(json.dumps(notebook,indent=1,ensure_ascii=False)+'\n')
print('Built',len(cells),'cells;',sum(c['cell_type']=='code' for c in cells),'code cells')
