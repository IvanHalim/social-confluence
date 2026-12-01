# Social Confluence

A cross-platform data engineering project for collecting, unifying, processing and serving social-media observations. This is the **working v0.1 batch foundation** for the larger roadmap, with a direct export into Influence Observatory.

Start with **[Build_Social_Confluence_Step_by_Step.ipynb](Build_Social_Confluence_Step_by_Step.ipynb)**. Its 26 explanation cells and 37 executable cells build the real pipeline inline, including a failure-and-retry experiment, replay, SQL analytics, exports and an interactive dashboard. It runs independently of this source folder.

Open **[Social_Confluence_Demo.html](Social_Confluence_Demo.html)** for an immediate browser preview. It is a portable snapshot with synthetic data, not a live collection service. No installation or network access is needed to inspect it.

## What is implemented

| Capability | Implementation |
| --- | --- |
| Sources | Read-only Reddit subreddit `/new` listings and Bluesky author feeds |
| Collection | Async HTTP, bounded pagination, durable cursors, explicit fresh scans |
| Reliability | Timeout, bounded retries, Retry-After, stale-checkpoint rejection |
| Raw layer | Content-addressed JSON envelopes, integrity checks, replay |
| Canonical layer | Strict Pydantic schema, UTC times, platform-qualified IDs, URL normalization |
| Storage | PostgreSQL or SQLite, with the same transaction and reconciliation logic |
| Data quality | Quarantine with raw-row references; relational invariant checks |
| Reconciliation | Idempotency, newer snapshots, stale observations, timestamp conflicts and tombstones |
| Analytics | SQL daily activity and shared-link views |
| Delivery | FastAPI, interactive dashboard, Observatory CSV, optional typed Parquet |
| Learning | Self-contained, executable build-along notebook and synthetic failure cases |

Kafka, Airflow, dbt, ClickHouse, MinIO, Mastodon and cloud deployment remain later stages. There are no pretend running services or configuration-only streaming claims in this release. The serving API, basic quality checks and Observatory bridge were brought forward so this version is useful end to end.

## Quick start: local demo

Requires Python 3.10+. From the extracted `social-confluence` folder:

```bash
python -m venv .venv
```

Activate the environment:

```bash
# macOS / Linux
source .venv/bin/activate

# Windows PowerShell
.venv\Scripts\Activate.ps1
```

Then:

```bash
python -m pip install -e ".[learn,postgres,parquet]"
python -m social_confluence demo
python -m social_confluence serve
```

Open **http://127.0.0.1:8766** for the dashboard and **http://127.0.0.1:8766/docs** for API documentation. Stop the server with Ctrl+C. Use `serve --port 8767` if needed.

In another activated terminal:

```bash
python -m notebook Build_Social_Confluence_Step_by_Step.ipynb
```

Choose the environment's Python kernel, then **Restart Kernel and Run All**. The default lesson uses SQLite, synthetic responses and mocked HTTP; no API credentials or live collection are required. It writes each run into a fresh folder under `notebook_output/social_confluence/` and preserves earlier runs.

The demo is safe to rerun. It produces **62 observations, 54 stored post keys, 53 active posts, 16 platform-scoped accounts, 2 quarantined records and 1 tombstone** across four pages. Differences between observations and unique posts are deliberate.

## Use PostgreSQL

The supplied Compose configuration runs PostgreSQL 16 and the local app, with named volumes and a synthetic demo seed:

```bash
docker compose up --build
```

Open http://127.0.0.1:8766. `docker compose down` stops services while retaining named volumes. The development password in `compose.yaml` is only for this loopback-bound local setup.

To run only the database and keep Python on your machine:

```bash
docker compose up -d postgres
```

Set the connection string in the same terminal used for the CLI:

```bash
# macOS / Linux
export DATABASE_URL='postgresql://confluence:confluence_local_demo@localhost:5432/confluence'

# Windows PowerShell
$env:DATABASE_URL = 'postgresql://confluence:confluence_local_demo@localhost:5432/confluence'
```

Then run `python -m social_confluence demo` and `python -m social_confluence serve`. A different PostgreSQL instance can be used through `DATABASE_URL` or the global `--database` option.

The storage contract has been tested on a real PostgreSQL 16.2 server and SQLite. Docker Compose is supplied as a deployment recipe; it was not executed in the validation environment because no Docker daemon was available.

## Collect real data

### Bluesky

The connector uses the public AppView's `app.bsky.feed.getAuthorFeed` endpoint, with `posts_no_replies` and pinned posts disabled. Start with a small, explicit target:

```bash
python -m social_confluence --database data/live.db --archive data/live_raw collect bluesky bsky.app --page-size 20 --max-pages 2
```

Run the same command again to resume its cursor. Once the sequence ends, collection does no further work until you pass `--fresh` to start a new scan from the head. Changing target or page size creates a separate source identity and checkpoint.

A live two-post request to `bsky.app` was normalized successfully during validation. No live post text or author records from that probe are distributed with this project. A passing small probe is not a guarantee of future API availability or complete historical coverage.

### Reddit

Use the official OAuth Data API with approved access. Supply an access token and a descriptive User-Agent through your environment:

```bash
# macOS / Linux — replace placeholders in your own terminal
export REDDIT_ACCESS_TOKEN='YOUR_APPROVED_ACCESS_TOKEN'
export REDDIT_USER_AGENT='linux:social-confluence:0.1 (by /u/YOUR_USERNAME)'
python -m social_confluence --database data/reddit.db --archive data/reddit_raw collect reddit python --page-size 25 --max-pages 2
```

In PowerShell, use `$env:REDDIT_ACCESS_TOKEN = '...'` and `$env:REDDIT_USER_AGENT = '...'`. Do not commit tokens or put them into saved notebook cells. `.env.example` documents variables; this application does not automatically load `.env` files.

The connector requires a supplied token; it does not create an application, request approval, or refresh expired tokens. HTTP 401/403 fails immediately without advancing the checkpoint. Replace an expired token and resume. The Reddit HTTP contract was tested with synthetic responses; no live Reddit test was performed because approved credentials were not supplied.

Current access requirements: [Reddit Data API guidance](https://support.reddithelp.com/hc/en-us/articles/16160319875092-Reddit-Data-API-Wiki) and [Responsible Builder Policy](https://support.reddithelp.com/hc/en-us/articles/42728983564564-Responsible-Builder-Policy).

### Collection semantics

- Pagination is a bounded batch scan, not a complete archive or firehose. Feed results can change between requests, and cursors may expire.
- `--fresh` explicitly replaces the cursor with a new head scan while preserving canonical posts. It invalidates older in-flight requests through the checkpoint revision.
- Repeated scans reconcile overlapping records. No timestamp watermark assumes that the feed is immutable or perfectly ordered.
- A failed HTTP request or malformed envelope leaves the checkpoint unchanged. A malformed row is quarantined inside the page transaction so other records can progress.
- Root response bodies and observation times are archived; authorization headers are not.
- Retry-After is respected. A requested wait beyond the local 30-second budget raises a deferred-retry error rather than retrying too early.
- Reposts seen in a Bluesky author feed are observations of the original post, not new repost-action records. This version does not reconstruct a full diffusion network.

## Replay, exports and quality

```bash
python -m social_confluence status
python -m social_confluence export --output exports --parquet
python -m social_confluence report --output My_Confluence_Dashboard.html
```

The export writes:

| File | Purpose |
| --- | --- |
| `observatory_posts.csv` | Exact five-column format for the existing Influence Observatory |
| `export_manifest.json` | Included rows, skipped rows and URL/identity policies |
| `posts.parquet` | Optional typed snapshot, including every canonical link and nullable source-specific metrics |

The CSV contains one row per post and chooses its first lexicographically sorted canonical URL. This avoids inflating post counts when a post shares several links. The export reports missing authors, overlong fields and rows beyond the Observatory's 10,000-row teaching limit. It preserves text rather than silently truncating it. Long IDs are deterministically shortened by hashing. Read the manifest before treating an export as complete.

Replay raw pages into a fresh database:

```bash
python -m social_confluence --database data/rebuilt.db --archive data/raw replay
python -m social_confluence --database data/rebuilt.db status
```

Replay uses the original observation timestamps and is safe to repeat. It rebuilds current records without asserting that archived API cursors are still resumable. Freshly replayed source checkpoints remain at the head. If you need to retain collection progress, back up and restore the database too.

Manual suppression is available for a platform-qualified key:

```bash
python -m social_confluence suppress reddit:t3_demo2
```

It excludes the key from serving and future replay into that database. **It does not erase raw archives.** Carry the suppression table across before rebuilding into a separate database. Real deletion reconciliation, historical erasure and retention enforcement require additional work; missing feed items are never automatically interpreted as deletions.

## Data contracts and correctness

- IDs are namespaced by platform. No cross-platform identity matching is performed.
- Creation and observation times are explicit UTC timestamps. `first_seen` is the earliest recorded observation; `last_seen` is the latest reconciled observation.
- Reconciliation follows observation time, not a claim of authoritative source edit ordering. A stale payload fetched later can still appear newer; snapshots cannot solve that without source revision information.
- Missing metrics remain null. Reddit score, Bluesky likes, replies and reposts are separate fields; the dashboard does not sum them into a misleading common popularity score.
- Identical raw pages have idempotent effects. Canonical post identity and observation identity are different keys.
- A same-time conflict hides the ambiguous key until a newer observation resolves it. The conflicting raw row remains in quarantine.
- Observed deletion tombstones remove content, author and links from serving. Historical raw content is retained.
- SQLite serializes writers with `BEGIN IMMEDIATE`; PostgreSQL uses a transaction advisory lock. This is a modest-volume correctness baseline, not a horizontally scalable implementation.
- Page records, observations, quarantine and checkpoints commit together. Raw file writes occur first, so an interrupted transaction can leave a recoverable uncommitted raw file.
- Views are recomputed from current canonical rows, so retries do not inflate daily aggregates. Large production systems may need partitioned data and incremental models.

## Serving API

| Endpoint | Result |
| --- | --- |
| `/health` | Database/schema readiness |
| `/api/posts?platform=reddit&q=library&limit=20&offset=0` | Filtered, paginated canonical posts |
| `/api/overview` | Counts, daily activity, links, outcomes and source checkpoints |
| `/api/quality` | Invariant checks |
| `/api/lineage?post_key=reddit:t3_demo2` | Observation receipts and archive references |
| `/api/export.csv` | Observatory-compatible download |
| `/api/export-manifest` | Export scope and exclusions |
| `/api/dashboard` | Bounded browser-view snapshot |

The dashboard embeds up to 500 posts, 200 batches, 200 quarantined rows and 1,000 lineage receipts. It displays the post sample limit; use the API/database for broader queries. The API is read-only at the HTTP layer and binds to loopback by default. Authentication, authorization and public deployment are not part of this local learning release.

## Verification

```bash
python -m pip install -e ".[dev,learn,postgres,parquet]"
python -m pytest -q
python tools/validate_notebook.py --write-outputs
```

Set `TEST_POSTGRES_DSN` to a disposable database to run the storage tests on PostgreSQL too. Tests create and remove isolated schemas, so the account needs schema-creation privileges. Alternatively, on supported development platforms:

```bash
python -m pip install pgserver
python tools/validate_postgres.py
```

This launches a temporary real PostgreSQL server over loopback TCP, runs the suite, then stops it. `pgserver` is only an optional developer utility, not an application dependency.

Optional browser checks:

```bash
python -m pip install playwright
python -m playwright install chromium
python tools/validate_browser.py
```

The notebook validator runs all cells in fresh IPython processes, both in the project and in a standalone folder, including top-level await. The standalone worker blocks imports of `social_confluence` and its submodules, simulating an uninstalled project even when an editable or wheel installation is present; other notebook dependencies remain available. The project worker keeps imports enabled for the package cross-check. It checks notebook schema, output counts and embedded dashboard JSON. It does not test a full Jupyter server/kernel transport. The browser validator checks both static and API-backed views, search, filtering, pagination, provenance, quarantine, download, hostile text handling and mobile layout.

Recorded evidence is in `benchmarks/`. The included GitHub Actions workflow runs tests with PostgreSQL and executes the notebook. It is supplied configuration, not a claim that it has already run in your GitHub account.

To update the lesson after editing source: `python tools/build_notebook.py`, then rerun the validator. Regeneration overwrites the notebook; keep personal lesson edits separately.

## Project map and next steps

| Path | Responsibility |
| --- | --- |
| `social_confluence/models.py` | Source/page contracts and canonical post schema |
| `social_confluence/connectors/` | Official API requests, retries and authentication boundaries |
| `social_confluence/normalize.py` | Platform mapping, UTC and URL rules |
| `social_confluence/storage.py` | SQL schema, raw archive, transactions, reconciliation |
| `social_confluence/pipeline.py` | Resumable collection and replay |
| `social_confluence/analytics.py` | SQL views, quality checks, CSV and Parquet exports |
| `social_confluence/api.py`, `web/` | Read-only serving and browser dashboard |
| `social_confluence/demo.py` | Synthetic API-shaped fixtures |
| `tests/`, `tools/`, `benchmarks/` | Tests, reproducibility tools and recorded results |
| `examples/exports/` | Ready-to-import synthetic CSV, manifest and Parquet |

The original roadmap remains: v0.2 Kafka/MinIO/partitioned Parquet; v0.3 Airflow/dbt/ClickHouse; v0.4 monitoring and Mastodon; v0.5 richer Observatory integration; v0.6 AWS/Terraform. Extend from this tested batch contract rather than treating a list of service names as an implemented platform.

Original code and synthetic data are covered by the included MIT license. References: [Bluesky author feeds](https://docs.bsky.app/docs/api/app-bsky-feed-get-author-feed), [Reddit API](https://www.reddit.com/dev/api/), [PostgreSQL INSERT](https://www.postgresql.org/docs/16/sql-insert.html), [Pydantic validators](https://docs.pydantic.dev/latest/concepts/validators/).
