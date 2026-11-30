import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import os
import random
import httpx
from ..models import Page, now_utc
from ..normalize import page_items


class FetchError(RuntimeError):
    pass


class RetryDeferred(FetchError):
    """Do not shorten a server-requested delay to fit a local wait budget."""


def retry_seconds(headers, attempt, rng, now=None):
    value = headers.get("retry-after")
    if value:
        try:
            delay = float(value)
        except ValueError:
            try:
                date = parsedate_to_datetime(value)
                delay = (date - (now or datetime.now(timezone.utc))).total_seconds()
            except (ValueError,TypeError):
                delay = 0
        return max(0.0,delay)
    return min(2**attempt,16) + rng.uniform(0,0.25)


class HTTPConnector:
    """Read-only official API calls. Inject a client/sleeper for deterministic tests."""
    def __init__(self, source, client=None, token=None, user_agent=None, attempts=4,
                 max_wait=30, sleep=asyncio.sleep, clock=now_utc, seed=0):
        if attempts < 1 or max_wait < 0:
            raise ValueError("Invalid retry configuration")
        self.source,self.client = source,client
        self.token = token if token is not None else os.getenv("REDDIT_ACCESS_TOKEN")
        self.user_agent = user_agent or os.getenv("REDDIT_USER_AGENT")
        if source.platform == "reddit" and (not self.token or not self.user_agent):
            raise ValueError("Reddit collection requires REDDIT_ACCESS_TOKEN and REDDIT_USER_AGENT")
        self.attempts,self.max_wait,self.sleep,self.clock = attempts,max_wait,sleep,clock
        self.rng = random.Random(seed)

    def request(self,cursor):
        params = {"limit":self.source.page_size}
        if self.source.platform == "reddit":
            url = f"https://oauth.reddit.com/r/{self.source.target}/new"
            params["raw_json"] = 1
            if cursor:params["after"] = cursor
            headers = {"Authorization":f"Bearer {self.token}","User-Agent":self.user_agent}
        else:
            url = "https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed"
            params.update(actor=self.source.target,filter="posts_no_replies",includePins="false")
            if cursor:params["cursor"] = cursor
            headers = {"User-Agent":"social-confluence/0.1 (read-only learning client)"}
        return url,params,headers

    async def fetch(self,cursor=None):
        if self.client is None:
            async with httpx.AsyncClient(timeout=20,follow_redirects=False) as client:
                return await self._fetch(client,cursor)
        return await self._fetch(self.client,cursor)

    async def _fetch(self,client,cursor):
        url,params,headers = self.request(cursor)
        for attempt in range(self.attempts):
            response = None
            try:
                response = await client.get(url,params=params,headers=headers)
            except httpx.TransportError:
                if attempt == self.attempts-1:
                    raise FetchError("Transport failure; checkpoint unchanged") from None
            if response is not None and response.status_code == 200:
                try:
                    payload = response.json()
                    next_cursor = (payload["data"]["after"] if self.source.platform=="reddit"
                                   else payload.get("cursor"))
                    page = Page(self.source,cursor,next_cursor,self.clock(),payload)
                    page_items(page)
                except (ValueError,TypeError,KeyError,AttributeError):
                    raise FetchError("Malformed API envelope; checkpoint unchanged") from None
                return page
            if response is not None and response.status_code not in (429,500,502,503,504):
                raise FetchError(f"HTTP {response.status_code}; check source access and credentials")
            if attempt == self.attempts-1:
                raise FetchError("Retry budget exhausted; checkpoint unchanged")
            delay = retry_seconds(response.headers if response is not None else {},attempt,self.rng)
            if delay > self.max_wait:
                raise RetryDeferred(f"Server requested {delay:g}s delay; retry later, checkpoint unchanged")
            await self.sleep(delay)
        raise AssertionError("Unreachable")
