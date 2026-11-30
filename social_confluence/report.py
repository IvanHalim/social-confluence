from pathlib import Path
import json
from .analytics import overview,quality_report,serving_posts,observatory_csv


def dashboard_data(db):
    summary=overview(db)
    targets={s['spec']['target'] for s in summary['sources']}
    return {**summary,'quality':quality_report(db),'posts':serving_posts(db,limit=500),
            'post_sample_limit':500,'dataset':'Synthetic demo' if targets and targets<= {'confluence_demo','demo.example'} else 'Collected data',
            'batches':[dict(row,counts=json.loads(row['counts_json'])) for row in db.rows('SELECT * FROM batches ORDER BY observed_at DESC,page_id LIMIT 200')],
            'quarantine':db.rows('''SELECT q.reason,o.event_id,o.row_number,o.post_key,b.page_id,b.observed_at,b.source_id
                                   FROM quarantine q JOIN observations o ON q.event_id=o.event_id
                                   JOIN batches b ON b.page_id=o.page_id ORDER BY b.observed_at DESC,o.event_id LIMIT 200'''),
            'lineage':db.rows('''SELECT o.*,b.observed_at FROM observations o JOIN batches b ON b.page_id=o.page_id
                                ORDER BY b.observed_at DESC,o.event_id LIMIT 1000''')}


def render_dashboard(data,csv_text='',export_manifest=None):
    template=Path(__file__).with_name('web').joinpath('index.html').read_text()
    payload=json.dumps({'data':data,'csv':csv_text,'export_manifest':export_manifest or {}},ensure_ascii=False)
    payload=payload.replace('<','\\u003c').replace('>','\\u003e').replace('&','\\u0026')
    return template.replace('__BOOTSTRAP__',payload)


def write_dashboard(db,path):
    content,manifest=observatory_csv(db)
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(render_dashboard(dashboard_data(db),content,manifest),encoding='utf-8')
    return path
