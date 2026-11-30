from contextlib import contextmanager
from pathlib import Path
import json
import os
import sqlite3
import tempfile
from pydantic import ValidationError
from .models import CanonicalPost, Page, canonical_json, digest, now_utc
from .normalize import page_items, normalize_item


SCHEMA = [
    "CREATE TABLE IF NOT EXISTS schema_info (version INTEGER PRIMARY KEY)",
    "INSERT INTO schema_info(version) VALUES (1) ON CONFLICT(version) DO NOTHING",
    """CREATE TABLE IF NOT EXISTS sources (
        source_id TEXT PRIMARY KEY, spec_json TEXT NOT NULL, cursor TEXT,
        complete INTEGER NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS batches (
        page_id TEXT PRIMARY KEY, source_id TEXT NOT NULL REFERENCES sources(source_id),
        observed_at TEXT NOT NULL, ingested_at TEXT NOT NULL, raw_ref TEXT NOT NULL,
        counts_json TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS posts (
        post_key TEXT PRIMARY KEY, platform TEXT NOT NULL, author_key TEXT,
        created_at TEXT NOT NULL, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
        text TEXT NOT NULL, is_deleted INTEGER NOT NULL CHECK(is_deleted IN (0,1)),
        is_conflicted INTEGER NOT NULL DEFAULT 0,
        content_hash TEXT NOT NULL, canonical_json TEXT NOT NULL,
        last_page_id TEXT NOT NULL REFERENCES batches(page_id))""",
    """CREATE TABLE IF NOT EXISTS post_links (
        post_key TEXT NOT NULL REFERENCES posts(post_key) ON DELETE CASCADE,
        url TEXT NOT NULL, PRIMARY KEY(post_key,url))""",
    """CREATE TABLE IF NOT EXISTS observations (
        event_id TEXT PRIMARY KEY, page_id TEXT NOT NULL REFERENCES batches(page_id),
        row_number INTEGER NOT NULL, post_key TEXT, payload_hash TEXT NOT NULL, status TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS quarantine (
        event_id TEXT PRIMARY KEY REFERENCES observations(event_id), reason TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS suppressions (
        post_key TEXT PRIMARY KEY, suppressed_at TEXT NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS idx_posts_time ON posts(created_at,post_key)",
    "CREATE INDEX IF NOT EXISTS idx_posts_platform ON posts(platform,is_deleted)",
    "CREATE INDEX IF NOT EXISTS idx_observations_post ON observations(post_key)",
    """CREATE VIEW IF NOT EXISTS daily_activity AS
        SELECT substr(created_at,1,10) AS day, platform, COUNT(*) AS posts,
               COUNT(DISTINCT author_key) AS authors
        FROM posts WHERE is_deleted=0 AND is_conflicted=0 GROUP BY substr(created_at,1,10),platform""",
    """CREATE VIEW IF NOT EXISTS shared_links AS
        SELECT l.url,COUNT(*) AS posts,COUNT(DISTINCT p.author_key) AS authors,
               COUNT(DISTINCT p.platform) AS platforms
        FROM post_links l JOIN posts p ON p.post_key=l.post_key
        WHERE p.is_deleted=0 AND p.is_conflicted=0 GROUP BY l.url""",
]


class StaleCheckpoint(RuntimeError):
    pass


class RawArchive:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True,exist_ok=True)

    def write(self,page):
        path = self.root / f"{page.page_id}.json"
        content = canonical_json(page.to_dict()).encode()
        if path.exists():
            if path.read_bytes() != content:
                raise ValueError("Archive hash collision or damaged file")
            return path.name
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.root,delete=False,suffix=".tmp") as stream:
                temporary = Path(stream.name)
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            if temporary and temporary.exists():temporary.unlink()
        return path.name

    def pages(self):
        result = []
        for path in self.root.glob("*.json"):
            page = Page.from_dict(json.loads(path.read_text()))
            if path.stem != page.page_id:
                raise ValueError(f"Archive integrity check failed: {path.name}")
            result.append(page)
        return sorted(result,key=lambda p:(p.observed_at,p.page_id))


class Database:
    """Same parameterized SQL and transaction boundaries for SQLite and PostgreSQL."""
    def __init__(self,url):
        self.url = str(url)
        self.postgres = self.url.startswith(("postgresql://","postgres://"))
        if self.postgres:
            import psycopg
            from psycopg.rows import dict_row
            self.connection = psycopg.connect(self.url,autocommit=True,row_factory=dict_row)
        else:
            if self.url.startswith("sqlite:///"):self.url = self.url[len("sqlite:///"):]
            if self.url != ":memory:":Path(self.url).parent.mkdir(parents=True,exist_ok=True)
            self.connection = sqlite3.connect(self.url,isolation_level=None,timeout=30)
            self.connection.row_factory = sqlite3.Row
            self.connection.execute("PRAGMA foreign_keys=ON")
            self.connection.execute("PRAGMA journal_mode=WAL")
        with self.transaction():
            for statement in SCHEMA:self.execute(statement)
            versions = [r["version"] for r in self.rows("SELECT version FROM schema_info")]
            if versions != [1]:raise ValueError("Unsupported database schema version")

    def execute(self,sql,params=()):
        if self.postgres:sql = sql.replace("CREATE VIEW IF NOT EXISTS","CREATE OR REPLACE VIEW")
        return self.connection.execute(sql.replace("?","%s") if self.postgres else sql,params)

    def rows(self,sql,params=()):
        return [dict(row) for row in self.execute(sql,params).fetchall()]

    def one(self,sql,params=()):
        row = self.execute(sql,params).fetchone()
        return dict(row) if row is not None else None

    @contextmanager
    def transaction(self):
        self.execute("BEGIN" if self.postgres else "BEGIN IMMEDIATE")
        try:
            if self.postgres:
                # v0.1 serializes writers, including overlapping sources sharing a post.
                self.execute("SELECT pg_advisory_xact_lock(814592216)")
            yield
            self.execute("COMMIT")
        except BaseException:
            self.execute("ROLLBACK")
            raise

    def close(self):
        self.connection.close()


def validation_reason(error):
    if isinstance(error,ValidationError):
        return "; ".join(".".join(str(k) for k in e['loc'])+":"+e['type']
                         for e in error.errors(include_input=False))[:500]
    if isinstance(error,KeyError):return "Missing field: " + str(error.args[0])[:100]
    if isinstance(error,(TypeError,AttributeError,OverflowError,OSError)):
        return "Invalid field shape or timestamp"
    return str(error)[:500]


class Store:
    def __init__(self,database,archive):
        self.db,self.archive = database,archive

    def checkpoint(self,source):
        row = self.db.one("SELECT * FROM sources WHERE source_id=?",(source.source_id,))
        return row or {"source_id":source.source_id,"cursor":None,"complete":0,"revision":0}

    def register(self,source):
        from dataclasses import asdict
        self.db.execute("""INSERT INTO sources(source_id,spec_json,updated_at) VALUES(?,?,?)
                          ON CONFLICT(source_id) DO NOTHING""",
                        (source.source_id,canonical_json(asdict(source)),now_utc()))

    def fresh_scan(self,source):
        with self.db.transaction():
            self.register(source)
            self.db.execute("""UPDATE sources SET cursor=NULL,complete=0,revision=revision+1,
                              updated_at=? WHERE source_id=?""",(now_utc(),source.source_id))

    def reconcile(self,post,page_id):
        if self.db.one("SELECT post_key FROM suppressions WHERE post_key=?",(post.post_key,)):
            return "suppressed"
        old = self.db.one("SELECT * FROM posts WHERE post_key=?",(post.post_key,))
        if old and post.observed_at < old["first_seen"]:
            self.db.execute("UPDATE posts SET first_seen=? WHERE post_key=?",(post.observed_at,post.post_key))
        if old and post.observed_at < old["last_seen"]:
            return "stale"
        if old and post.content_hash == old["content_hash"] and not old["is_conflicted"]:
            self.db.execute("UPDATE posts SET last_seen=? WHERE post_key=?",(post.observed_at,post.post_key))
            return "unchanged"
        if old and post.observed_at == old["last_seen"]:
            self.db.execute("UPDATE posts SET is_conflicted=1 WHERE post_key=?",(post.post_key,))
            raise ValueError("Conflicting snapshots have the same observation timestamp")
        self.db.execute("""INSERT INTO posts(post_key,platform,author_key,created_at,first_seen,last_seen,
            text,is_deleted,content_hash,canonical_json,last_page_id) VALUES(?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(post_key) DO UPDATE SET author_key=excluded.author_key,created_at=excluded.created_at,
            last_seen=excluded.last_seen,text=excluded.text,is_deleted=excluded.is_deleted,
            content_hash=excluded.content_hash,canonical_json=excluded.canonical_json,last_page_id=excluded.last_page_id,
            is_conflicted=0""",
            (post.post_key,post.platform,post.author_key,post.created_at,
             old["first_seen"] if old else post.observed_at,post.observed_at,post.text,
             int(post.is_deleted),post.content_hash,post.model_dump_json(),page_id))
        self.db.execute("DELETE FROM post_links WHERE post_key=?",(post.post_key,))
        for url in post.links:
            self.db.execute("INSERT INTO post_links(post_key,url) VALUES(?,?)",(post.post_key,url))
        return "deleted" if post.is_deleted else "updated" if old else "inserted"

    def apply(self,page,advance=True,expected_revision=0,fail_before_checkpoint=False):
        items = page_items(page)
        raw_ref = self.archive.write(page)
        counts = {k:0 for k in ("inserted","updated","deleted","unchanged","stale","quarantined","suppressed")}
        with self.db.transaction():
            if self.db.one("SELECT page_id FROM batches WHERE page_id=?",(page.page_id,)):
                return {"page_id":page.page_id,"already_committed":True,"rows":0,**counts}
            self.register(page.source)
            checkpoint = self.checkpoint(page.source)
            if advance and (checkpoint["revision"] != expected_revision or checkpoint["complete"]
                            or checkpoint["cursor"] != page.cursor):
                raise StaleCheckpoint("Another writer or fresh scan changed this source checkpoint")
            self.db.execute("""INSERT INTO batches(page_id,source_id,observed_at,ingested_at,raw_ref,counts_json)
                VALUES(?,?,?,?,?,?)""",(page.page_id,page.source.source_id,page.observed_at,now_utc(),raw_ref,"{}"))
            for index,item in enumerate(items):
                event_id = page.page_id + ":" + str(index)
                post_key,reason = None,None
                try:
                    post = normalize_item(page.source.platform,item,page.observed_at)
                    post_key = post.post_key
                    status = self.reconcile(post,page.page_id)
                except (ValueError,KeyError,TypeError,AttributeError,OverflowError,OSError) as error:
                    status,reason = "quarantined",validation_reason(error)
                counts[status] += 1
                self.db.execute("""INSERT INTO observations(event_id,page_id,row_number,post_key,payload_hash,status)
                    VALUES(?,?,?,?,?,?)""",(event_id,page.page_id,index,post_key,digest(item),status))
                if reason:
                    self.db.execute("INSERT INTO quarantine(event_id,reason) VALUES(?,?)",(event_id,reason))
            if fail_before_checkpoint:
                raise RuntimeError("Injected crash before commit")
            self.db.execute("UPDATE batches SET counts_json=? WHERE page_id=?",(canonical_json(counts),page.page_id))
            if advance:
                self.db.execute("""UPDATE sources SET cursor=?,complete=?,revision=revision+1,updated_at=?
                    WHERE source_id=?""",(page.next_cursor,int(page.next_cursor is None),now_utc(),page.source.source_id))
        return {"page_id":page.page_id,"already_committed":False,"rows":len(items),**counts}

    def suppress(self,post_key):
        """Hide a key from serving and replay; raw archives are NOT erased."""
        if not isinstance(post_key,str) or not post_key.startswith(("reddit:","bluesky:")):
            raise ValueError("Use a platform-qualified post key")
        with self.db.transaction():
            self.db.execute("INSERT INTO suppressions(post_key,suppressed_at) VALUES(?,?) ON CONFLICT(post_key) DO NOTHING",
                            (post_key,now_utc()))
            row = self.db.one("SELECT canonical_json FROM posts WHERE post_key=?",(post_key,))
            if row:
                data = CanonicalPost.model_validate_json(row["canonical_json"]).model_dump()
                data.update(text="",links=(),author_id=None,is_deleted=True)
                post = CanonicalPost(**data)
                self.db.execute("""UPDATE posts SET text='',author_key=NULL,is_deleted=1,canonical_json=?,content_hash=?
                    WHERE post_key=?""",(post.model_dump_json(),post.content_hash,post_key))
                self.db.execute("DELETE FROM post_links WHERE post_key=?",(post_key,))
