from contextlib import contextmanager
from typing import Literal
from fastapi import FastAPI,Query
from fastapi.responses import HTMLResponse,Response
from .storage import Database
from .analytics import serving_posts,overview,quality_report,observatory_csv
from .report import dashboard_data,render_dashboard


def create_app(database_url='data/confluence.db'):
    app=FastAPI(title='Social Confluence',version='0.1.0',description='Read-only serving API for collected observations.')

    @contextmanager
    def database():
        db=Database(database_url)
        try:yield db
        finally:db.close()

    @app.get('/',response_class=HTMLResponse)
    def index():
        return render_dashboard(None)

    @app.get('/health')
    def health():
        with database() as db:return {'status':'ok','schema_version':db.one('SELECT version FROM schema_info')['version']}

    @app.get('/api/dashboard')
    def dashboard():
        with database() as db:
            with db.transaction():return dashboard_data(db)

    @app.get('/api/posts')
    def posts(platform:Literal['reddit','bluesky']|None=None,q:str=Query('',max_length=200),
              limit:int=Query(100,ge=1,le=1000),offset:int=Query(0,ge=0)):
        with database() as db:return {'posts':serving_posts(db,platform,q,limit,offset),'limit':limit,'offset':offset}

    @app.get('/api/overview')
    def summary():
        with database() as db:return overview(db)

    @app.get('/api/quality')
    def quality():
        with database() as db:return quality_report(db)

    @app.get('/api/lineage')
    def lineage(post_key:str=Query(min_length=1,max_length=600),limit:int=Query(100,ge=1,le=1000)):
        with database() as db:
            return {'observations':db.rows('''SELECT o.*,b.observed_at,b.raw_ref FROM observations o
                JOIN batches b ON b.page_id=o.page_id WHERE o.post_key=? ORDER BY b.observed_at,o.event_id LIMIT ?''',(post_key,limit))}

    @app.get('/api/export.csv')
    def export():
        with database() as db:content,manifest=observatory_csv(db)
        return Response(content,media_type='text/csv',headers={'Content-Disposition':'attachment; filename="observatory_posts.csv"',
                        'X-Export-Rows':str(manifest['rows']),'X-Export-Skipped':str(sum(manifest['skipped'].values()))})

    @app.get('/api/export-manifest')
    def export_manifest():
        with database() as db:return observatory_csv(db)[1]

    return app
