"""Fictional public-library and community-science posts, shaped like API responses."""
from copy import deepcopy
from datetime import datetime,timezone,timedelta
from .models import SourceSpec,Page,utc_iso
from .pipeline import collect


def reddit_item(number,text=None):
    day = number % 5
    stamp = datetime(2026,1,10+day,8,number%60,tzinfo=timezone.utc)
    topic = number % 4
    urls = ['https://example.org/library/events?utm_source=reddit',
            'https://example.org/science/water?id=7','https://example.org/garden/guide','https://example.org/transit/map']
    return {'kind':'t3','data':{'name':f't3_demo{number}','author':f'demo_reader_{number%9}',
            'author_fullname':f't2_demou{number%9}','created_utc':stamp.timestamp(),
            'title':f'Community notebook {number}: '+['library events','water sampling','garden day','transit map'][topic],
            'selftext':text if text is not None else 'A fictional update for our learning dataset.',
            'is_self':False,'url':urls[topic],'score':number-4,'num_comments':number%7}}


def bluesky_item(number,text=None):
    did=f'did:plc:demoreader{number%7}'
    url=['https://example.org/library/events?utm_source=bluesky','https://example.org/science/water?id=7',
         'https://example.org/garden/guide','https://example.org/transit/map'][number%4]
    stamp=datetime(2026,1,10+number%5,9,number%60,tzinfo=timezone.utc)
    return {'post':{'uri':f'at://{did}/app.bsky.feed.post/demo{number}','cid':f'demo-cid-{number}',
            'author':{'did':did,'handle':f'demo{number%7}.example'},
            'record':{'$type':'app.bsky.feed.post','createdAt':utc_iso(stamp),
                      'text':text if text is not None else f'Community field note {number}. Details: {url}',
                      'facets':[{'index':{'byteStart':0,'byteEnd':1},'features':[{'$type':'app.bsky.richtext.facet#link','uri':url}]}]},
            'likeCount':number%17,'replyCount':number%5,'repostCount':number%3}}


def demo_pages():
    reddit=SourceSpec('reddit','confluence_demo',50)
    bluesky=SourceSpec('bluesky','demo.example',50)
    def rpage(items,cursor,next_cursor,stamp):
        return Page(reddit,cursor,next_cursor,utc_iso(stamp),{'kind':'Listing','data':{'after':next_cursor,'children':items}})
    def bpage(items,cursor,next_cursor,stamp):
        return Page(bluesky,cursor,next_cursor,utc_iso(stamp),{'feed':items,**({'cursor':next_cursor} if next_cursor else {})})
    ritems=[reddit_item(i) for i in range(28)]
    bitems=[bluesky_item(i) for i in range(24)]
    malformed=reddit_item(900);malformed['data']['created_utc']='not-a-date'
    bad_b=bluesky_item(901);bad_b['post']['record']['createdAt']='2026-01-12T09:00:00'
    updated=deepcopy(ritems[2]);updated['data']['selftext']='Updated meeting room: the east reading room.';updated['data']['score']=20
    deleted=deepcopy(ritems[3]);deleted['data']['selftext']='[deleted]'
    late=reddit_item(77);late['data']['created_utc']=datetime(2025,12,20,tzinfo=timezone.utc).timestamp()
    updated_b=deepcopy(bitems[4]);updated_b['post']['likeCount']=80
    hostile=bluesky_item(78,'<img src=x onerror="window.BAD=true"> This is inert sample text, not HTML.')
    return [rpage(ritems+[deepcopy(ritems[0]),malformed],None,'demo-next','2026-01-16T10:00:00Z'),
            bpage(bitems+[bad_b],None,'demo-next','2026-01-16T10:01:00Z'),
            rpage([updated,deleted,late,deepcopy(ritems[5])],'demo-next',None,'2026-01-17T10:00:00Z'),
            bpage([updated_b,hostile,deepcopy(bitems[0])],'demo-next',None,'2026-01-17T10:01:00Z')]


class FixtureConnector:
    def __init__(self,pages):
        if not pages:raise ValueError('Need at least one fixture page')
        self.source=pages[0].source
        if any(p.source!=self.source for p in pages):raise ValueError('Fixture source mismatch')
        self.pages={page.cursor:page for page in pages}

    async def fetch(self,cursor=None):
        return self.pages[cursor]


async def load_demo(store):
    pages=demo_pages();reports=[]
    for platform in ('reddit','bluesky'):
        connector=FixtureConnector([p for p in pages if p.source.platform==platform])
        reports.extend(await collect(store,connector,max_pages=5))
    return reports
