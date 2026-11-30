import argparse
import asyncio
import json
import os
from pathlib import Path
from .models import SourceSpec
from .storage import Database,RawArchive,Store
from .demo import load_demo
from .pipeline import collect,replay
from .connectors import HTTPConnector
from .analytics import overview,quality_report,export_files
from .report import write_dashboard


def main():
    parser=argparse.ArgumentParser(description='Social Confluence: collect, reconcile and serve social observations.')
    parser.add_argument('--database',default=os.getenv('DATABASE_URL','data/confluence.db'))
    parser.add_argument('--archive',type=Path,default=Path(os.getenv('RAW_ARCHIVE','data/raw')))
    sub=parser.add_subparsers(dest='command',required=True)
    sub.add_parser('demo',help='Ingest the deterministic synthetic fixtures; safe to rerun')
    command=sub.add_parser('collect',help='Read a bounded batch from an official API')
    command.add_argument('platform',choices=('reddit','bluesky'))
    command.add_argument('target',help='Subreddit name, Bluesky handle or DID')
    command.add_argument('--page-size',type=int,default=50)
    command.add_argument('--max-pages',type=int,default=5)
    command.add_argument('--fresh',action='store_true',help='Start a new head scan; otherwise resume the saved cursor')
    sub.add_parser('replay',help='Replay archived pages into this database; API checkpoints are not advanced')
    sub.add_parser('status',help='Show counts, source checkpoints and quality invariants')
    command=sub.add_parser('export',help='Export for Influence Observatory and optionally Parquet')
    command.add_argument('--output',type=Path,default=Path('exports'))
    command.add_argument('--parquet',action='store_true')
    command=sub.add_parser('report',help='Write a standalone interactive HTML dashboard')
    command.add_argument('--output',type=Path,default=Path('Social_Confluence_Demo.html'))
    command=sub.add_parser('suppress',help='Hide a post from serving/replay; does not erase raw archives')
    command.add_argument('post_key')
    command=sub.add_parser('serve',help='Run the local dashboard and read-only API')
    command.add_argument('--host',default='127.0.0.1')
    command.add_argument('--port',type=int,default=8766)
    args=parser.parse_args()
    if args.command=='serve':
        import uvicorn
        from .api import create_app
        uvicorn.run(create_app(args.database),host=args.host,port=args.port)
        return
    db=Database(args.database)
    store=Store(db,RawArchive(args.archive))
    try:
        if args.command=='demo':result=asyncio.run(load_demo(store))
        elif args.command=='collect':
            source=SourceSpec(args.platform,args.target,args.page_size)
            result=asyncio.run(collect(store,HTTPConnector(source),args.max_pages,args.fresh))
        elif args.command=='replay':result=replay(store)
        elif args.command=='status':result={'overview':overview(db),'quality':quality_report(db)}
        elif args.command=='export':result=export_files(db,args.output,args.parquet)
        elif args.command=='report':result={'path':str(write_dashboard(db,args.output))}
        else:store.suppress(args.post_key);result={'suppressed':args.post_key,'raw_archive_erased':False}
        print(json.dumps(result,indent=2))
    finally:db.close()


if __name__=='__main__':main()
