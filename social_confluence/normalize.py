from datetime import datetime, timezone
import re
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
from .models import CanonicalPost, utc_iso


def canonical_url(value):
    """Match Influence Observatory's URL convention; never fetch shared links."""
    parts = urlsplit(value.strip())
    if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
        raise ValueError("Expected an absolute HTTP(S) URL")
    if parts.username is not None or parts.password is not None:
        raise ValueError("Credentials are not allowed in shared links")
    host = parts.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    scheme = parts.scheme.lower()
    if port is not None and (scheme, port) not in (("http",80),("https",443)):
        host += f":{port}"
    query = [(k,v) for k,v in parse_qsl(parts.query,keep_blank_values=True)
             if not k.lower().startswith("utm_") and k.lower() not in ("fbclid","gclid")]
    return urlunsplit((scheme,host,parts.path or "/",urlencode(sorted(query)),""))


def extract_links(text, candidates=()):
    values = list(candidates)
    for value in re.findall(r"https?://[^\s<>\"\[\]]+", text):
        value = value.rstrip(".,;!?")
        while value.endswith(")") and value.count(")") > value.count("("):
            value = value[:-1]
        values.append(value)
    result, flags = set(), set()
    for value in values:
        try:
            # Text extraction is intentionally conservative; structured links are preferable.
            result.add(canonical_url(value))
        except (ValueError, AttributeError, TypeError):
            flags.add("invalid_link_dropped")
    return tuple(sorted(result)), tuple(sorted(flags))


def page_items(page):
    """A malformed response envelope fails the whole page, not individual rows."""
    payload = page.payload
    if page.source.platform == "reddit":
        if not isinstance(payload,dict) or payload.get("kind") != "Listing":
            raise ValueError("Expected Reddit Listing")
        data = payload.get("data")
        if not isinstance(data,dict) or not isinstance(data.get("children"),list):
            raise ValueError("Reddit response needs data.children")
        if "after" not in data or data["after"] != page.next_cursor:
            raise ValueError("Reddit cursor does not match envelope")
        return data["children"]
    if not isinstance(payload,dict) or not isinstance(payload.get("feed"),list):
        raise ValueError("Bluesky response needs feed")
    if payload.get("cursor") != page.next_cursor:
        raise ValueError("Bluesky cursor does not match envelope")
    return payload["feed"]


def normalize_reddit(item, observed_at):
    if not isinstance(item,dict) or item.get("kind") != "t3" or not isinstance(item.get("data"),dict):
        raise ValueError("Expected a Reddit t3 submission")
    data = item["data"]
    post_id = data["name"]
    if not isinstance(post_id,str) or not re.fullmatch(r"t3_[A-Za-z0-9]+",post_id):
        raise ValueError("Invalid Reddit submission fullname")
    stamp = data["created_utc"]
    if type(stamp) not in (int,float):
        raise ValueError("created_utc must be an epoch number")
    created = utc_iso(datetime.fromtimestamp(stamp, timezone.utc))
    title, body = data.get("title",""), data.get("selftext","")
    if not isinstance(title,str) or not isinstance(body,str):
        raise ValueError("Reddit title and selftext must be strings")
    deleted = body in ("[deleted]","[removed]") or bool(data.get("removed_by_category"))
    author, flags = None, []
    if data.get("author") not in (None,"[deleted]"):
        author = data.get("author_fullname")
        if not author:
            author = "username:" + str(data["author"])
            flags.append("author_uses_username_fallback")
    text = "\n\n".join(s for s in (title,body) if s)
    links, link_flags = extract_links(text,[data["url"]] if not data.get("is_self",False) and data.get("url") else [])
    permalink = "https://www.reddit.com/comments/" + post_id[3:] + "/"
    return CanonicalPost(platform="reddit",post_id=post_id,author_id=None if deleted else author,
                         created_at=created,observed_at=observed_at,text="" if deleted else text,
                         permalink=permalink,links=() if deleted else links,score=data.get("score"),
                         replies=data.get("num_comments"),is_deleted=deleted,
                         quality_flags=tuple(sorted(set(flags+list(link_flags)))))


def normalize_bluesky(item, observed_at):
    if not isinstance(item,dict) or not isinstance(item.get("post"),dict):
        raise ValueError("Expected Bluesky feed item with post")
    post = item["post"]
    uri = post["uri"]
    match = re.fullmatch(r"at://(did:[A-Za-z0-9:.%-]+)/app\.bsky\.feed\.post/([A-Za-z0-9._~-]+)",uri)
    if not match:
        raise ValueError("Invalid Bluesky post URI")
    author = post["author"]["did"]
    if author != match.group(1):
        raise ValueError("Bluesky URI owner does not match author DID")
    record = post["record"]
    if record.get("$type","app.bsky.feed.post") != "app.bsky.feed.post":
        raise ValueError("Unsupported Bluesky record type")
    text = record["text"]
    if not isinstance(text,str):
        raise ValueError("Bluesky text must be a string")
    candidates = []
    for facet in record.get("facets",[]):
        for feature in facet.get("features",[]):
            if feature.get("$type") == "app.bsky.richtext.facet#link":
                candidates.append(feature.get("uri"))
    for embed in (post.get("embed",{}),record.get("embed",{})):
        if isinstance(embed,dict) and isinstance(embed.get("external"),dict):
            candidates.append(embed["external"].get("uri"))
    links, flags = extract_links(text,candidates)
    if item.get("reason",{}).get("$type") == "app.bsky.feed.defs#reasonRepost":
        flags = tuple(sorted(set(flags+('original_seen_via_repost',))))
    return CanonicalPost(platform="bluesky",post_id=uri,author_id=author,
                         created_at=record["createdAt"],observed_at=observed_at,text=text,
                         permalink=f"https://bsky.app/profile/{author}/post/{match.group(2)}",
                         links=links,likes=post.get("likeCount"),replies=post.get("replyCount"),
                         reposts=post.get("repostCount"),quality_flags=flags)


def normalize_item(platform,item,observed_at):
    if platform == "reddit":
        return normalize_reddit(item,observed_at)
    if platform == "bluesky":
        return normalize_bluesky(item,observed_at)
    raise ValueError("Unknown platform")
