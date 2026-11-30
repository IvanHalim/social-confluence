from collections import Counter
from datetime import datetime
from pathlib import Path
import csv
import io
import json
from .models import CanonicalPost, digest


def serving_posts(db,platform=None,query="",limit=100,offset=0):
    if platform not in (None,"reddit","bluesky"):
        raise ValueError("Unknown platform")
    if not 1 <= limit <= 10000 or offset < 0:
        raise ValueError("Invalid pagination")
    where,params = ["is_deleted=0","is_conflicted=0"],[]
    if platform:
        where.append("platform=?");params.append(platform)
    if query:
        where.append("LOWER(text) LIKE ? ESCAPE '!'")
        params.append("%"+query.lower().replace("!","!!").replace("%","!%").replace("_","!_")+"%")
    rows = db.rows("SELECT * FROM posts WHERE "+" AND ".join(where)+
                   " ORDER BY created_at DESC,post_key LIMIT ? OFFSET ?",(*params,limit,offset))
    return [{**json.loads(row["canonical_json"]),"post_key":row["post_key"],
             "author_key":row["author_key"],"first_seen":row["first_seen"],"last_seen":row["last_seen"],
             "last_page_id":row["last_page_id"]} for row in rows]


def overview(db):
    counts = {"posts":db.one("SELECT COUNT(*) AS n FROM posts WHERE is_deleted=0 AND is_conflicted=0")["n"],
              "authors":db.one("SELECT COUNT(DISTINCT author_key) AS n FROM posts WHERE is_deleted=0 AND is_conflicted=0")["n"],
              "batches":db.one("SELECT COUNT(*) AS n FROM batches")["n"],
              "observations":db.one("SELECT COUNT(*) AS n FROM observations")["n"],
              "quarantined":db.one("SELECT COUNT(*) AS n FROM quarantine")["n"],
              "tombstones":db.one("SELECT COUNT(*) AS n FROM posts WHERE is_deleted=1")["n"],
              "conflicted":db.one("SELECT COUNT(*) AS n FROM posts WHERE is_conflicted=1")["n"]}
    return {"counts":counts,"daily":db.rows("SELECT * FROM daily_activity ORDER BY day,platform"),
            "links":db.rows("SELECT * FROM shared_links ORDER BY posts DESC,url LIMIT 20"),
            "outcomes":db.rows("SELECT status,COUNT(*) AS count FROM observations GROUP BY status ORDER BY status"),
            "sources":[{**row,"spec":json.loads(row["spec_json"])}
                       for row in db.rows("SELECT * FROM sources ORDER BY source_id")]}


def quality_report(db):
    checks = {
        "orphan_links":db.one("SELECT COUNT(*) AS n FROM post_links l LEFT JOIN posts p ON l.post_key=p.post_key WHERE p.post_key IS NULL")["n"],
        "deleted_posts_with_content":db.one("SELECT COUNT(*) AS n FROM posts WHERE is_deleted=1 AND (text<>'' OR author_key IS NOT NULL)")["n"],
        "links_on_deleted_posts":db.one("SELECT COUNT(*) AS n FROM post_links l JOIN posts p ON l.post_key=p.post_key WHERE p.is_deleted=1")["n"],
        "unaccounted_observations":db.one("""SELECT COUNT(*) AS n FROM observations o LEFT JOIN quarantine q ON o.event_id=q.event_id
            WHERE (o.status='quarantined' AND q.event_id IS NULL) OR (o.status<>'quarantined' AND q.event_id IS NOT NULL)""")["n"],
    }
    return {"passed":not any(checks.values()),"invariant_violations":checks,
            "quarantine_is_expected_data":db.one("SELECT COUNT(*) AS n FROM quarantine")["n"]}


def export_id(value,platform):
    return value if len(value)<=200 else platform+":"+digest(value)


def observatory_csv(db,max_rows=10000):
    """One row per post. Use one deterministic URL to avoid multiplying posts."""
    stream = io.StringIO(newline="")
    if not 1<=max_rows<=10000:raise ValueError("Observatory export allows 1..10000 rows")
    writer = csv.DictWriter(stream,fieldnames=["post_id","account_id","timestamp","text","url"])
    writer.writeheader()
    included,skipped,multi_link = 0,Counter(),0
    rows = db.rows("SELECT * FROM posts WHERE is_deleted=0 AND is_conflicted=0 ORDER BY created_at,post_key")
    for row in rows:
        post = CanonicalPost.model_validate_json(row["canonical_json"])
        if not post.author_key:
            skipped["missing_author"]+=1;continue
        if len(post.text)>20000:
            skipped["text_exceeds_observatory_limit"]+=1;continue
        if post.links and len(post.links[0])>4000:
            skipped["url_exceeds_observatory_limit"]+=1;continue
        if not post.text.strip() and not post.links:
            skipped["no_text_or_link"]+=1;continue
        if included>=max_rows:
            skipped["observatory_row_limit"]+=1;continue
        writer.writerow({"post_id":export_id(post.post_key,post.platform),
                         "account_id":export_id(post.author_key,post.platform),
                         "timestamp":post.created_at,"text":post.text,"url":post.links[0] if post.links else ""})
        included+=1
        multi_link+=len(post.links)>1
    return stream.getvalue(),{"rows":included,"skipped":dict(skipped),"posts_with_multiple_links":multi_link,
                             "url_policy":"One lexicographically first canonical URL per post; all links remain in the database/Parquet.",
                             "account_policy":"Namespaced platform IDs; no cross-platform identity matching."}


def export_files(db,directory,parquet=False):
    directory = Path(directory);directory.mkdir(parents=True,exist_ok=True)
    content,report = observatory_csv(db)
    (directory/"observatory_posts.csv").write_text(content,encoding="utf-8")
    (directory/"export_manifest.json").write_text(json.dumps(report,indent=2)+"\n")
    if parquet:
        import pyarrow as pa
        import pyarrow.parquet as pq
        schema = pa.schema([("post_key",pa.string()),("platform",pa.string()),("author_key",pa.string()),
                            ("created_at",pa.timestamp('us',tz='UTC')),("last_seen",pa.timestamp('us',tz='UTC')),
                            ("text",pa.string()),("permalink",pa.string()),("links",pa.list_(pa.string())),
                            ("score",pa.int64()),("likes",pa.int64()),("replies",pa.int64()),("reposts",pa.int64())],
                           metadata={b"social_confluence_schema":b"1"})
        rows=[]
        for record in db.rows("SELECT canonical_json,post_key,author_key,last_seen FROM posts WHERE is_deleted=0 AND is_conflicted=0 ORDER BY post_key"):
            post=json.loads(record["canonical_json"])
            post.update(post_key=record["post_key"],author_key=record["author_key"],last_seen=record["last_seen"])
            for key in ("created_at","last_seen"):post[key]=datetime.fromisoformat(post[key].replace("Z","+00:00"))
            rows.append(post)
        pq.write_table(pa.Table.from_pylist(rows,schema=schema),directory/"posts.parquet",compression="zstd")
    return report
