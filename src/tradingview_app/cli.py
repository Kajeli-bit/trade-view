from __future__ import annotations

import argparse
import hashlib
import html as html_module
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx


def _load_dotenv() -> None:
    env_path = Path(__file__).resolve().parent.parent.parent / ".env"
    if not env_path.exists():
        return
    with open(env_path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" in line:
                key, _, value = line.partition("=")
                key = key.strip()
                value = value.strip().strip("\"'")
                if key and key not in os.environ:
                    os.environ[key] = value


_load_dotenv()

from .dashboard import start_dashboard_server

_DASHBOARD_SERVER = None
from .db import SQLiteStore
from .events import event_status, fetch_events
from .news_sources import fetch_finnhub, normalize_finnhub
from .sentiment import BATCH_SIZE, analyze_sentiment, analyze_event_impact


def _google_rss(query: str) -> str:
    return "https://news.google.com/rss/search?" + urlencode({
        "q": query, "hl": "en-US", "gl": "US", "ceid": "US:en",
    })


# The Google News searches provide the fast alert lane. Publisher feeds below
# are restricted to publicly documented endpoints; RSS TTL and HTTP cache
# headers are honored even when they are longer than these polling intervals.
# Polling cannot beat the time a publisher or aggregator takes to post a story.
DEFAULT_RSS_PROVIDERS = [
    {"id": "google-news", "name": "Google News", "topic": "gold price & XAUUSD", "poll_seconds": 5, "relevance": "gold_or_macro", "url": _google_rss('"gold price" OR XAUUSD OR "gold futures" OR bullion OR COMEX')},
    {"id": "google-news", "name": "Google News", "topic": "miners, ETFs & central-bank gold", "poll_seconds": 5, "relevance": "gold_or_macro", "url": _google_rss('"gold miners" OR "gold mining" OR "gold ETF" OR GLD OR "central bank gold" OR "gold reserves"')},
    {"id": "google-news", "name": "Google News", "topic": "rates, inflation, dollar & gold", "poll_seconds": 5, "relevance": "gold_or_macro", "url": _google_rss('gold ("Federal Reserve" OR FOMC OR CPI OR inflation OR yields OR DXY OR "US dollar") OR bullion OR XAUUSD')},
    {"id": "google-news", "name": "Google News", "topic": "geopolitics & gold safe haven", "poll_seconds": 5, "relevance": "gold_or_macro", "url": _google_rss('gold (geopolitics OR sanctions OR war OR tariffs OR "safe haven") OR bullion OR XAUUSD')},
    {"id": "federal-reserve", "name": "Federal Reserve", "topic": "Fed policy and releases", "poll_seconds": 60, "relevance": "macro", "url": "https://www.federalreserve.gov/feeds/press_all.xml"},
    {"id": "bls", "name": "U.S. Bureau of Labor Statistics", "topic": "U.S. CPI releases", "poll_seconds": 300, "relevance": "macro", "url": "https://www.bls.gov/feed/cpi.rss"},
    {"id": "bls", "name": "U.S. Bureau of Labor Statistics", "topic": "latest U.S. economic indicators", "poll_seconds": 300, "relevance": "macro", "url": "https://www.bls.gov/feed/bls_latest.rss"},
    {"id": "bea", "name": "U.S. Bureau of Economic Analysis", "topic": "PCE inflation and GDP releases", "poll_seconds": 1020, "relevance": "macro", "url": "https://apps.bea.gov/rss/rss.xml"},
    {"id": "ecb", "name": "European Central Bank", "topic": "central-bank policy communications", "poll_seconds": 300, "relevance": "macro", "url": "https://www.ecb.europa.eu/rss/press.html"},
    {"id": "cnbc", "name": "CNBC", "topic": "financial markets and macro headlines", "poll_seconds": 3600, "relevance": "gold_or_macro", "url": "https://www.cnbc.com/id/10000664/device/rss/rss.html"},
]

_GOLD_TERMS = (
    "gold", "xauusd", "xau/usd", "bullion", "precious metal", "comex", "gold futures",
    "gold etf", "gold miner", "gold mining", "newmont", "barrick", "agnico eagle",
    "kinross", "anglogold", "gold fields", "franco-nevada", "wheaton precious",
    "harmony gold", "gdx", "gld", "iau",
)
_MACRO_TERMS = (
    "federal reserve", "fed chair", "fomc", "interest rate", "rate cut", "rate hike",
    "monetary policy", "central bank", "inflation", "consumer price", "cpi", "pce",
    "treasury yield", "bond yield", "real yield", "us dollar", "dollar index", "dxy",
    "payroll", "unemployment", "jobs report", "gdp", "recession", "trade tariff",
    "sanction", "geopolitical", "safe haven", "china gold", "gold reserve",
)
_DIRECT_GOLD_CATALYSTS = (
    "federal reserve", "fed chair", "fomc", "interest rate", "rate cut", "rate hike",
    "monetary policy", "central bank", "inflation", "consumer price", "cpi", "pce",
    "treasury yield", "bond yield", "real yield", "us dollar", "dollar index", "dxy",
    "payroll", "unemployment", "jobs report", "gdp", "recession",
)
_TRACKING_PARAMS = {"fbclid", "gclid", "ocid", "cmpid", "output"}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch gold-market and XAUUSD catalyst news into SQLite")
    parser.add_argument("--db-path", default="tradingview.db", help="Path to the SQLite database file")
    parser.add_argument("--limit", type=int, default=0, help="Deprecated compatibility option; all fetched feed items are stored.")
    parser.add_argument("--providers", nargs="*", default=None, help="Optional RSS/Atom feed URLs; defaults to gold-focused sources.")
    parser.add_argument("--poll-interval", type=float, default=5.0, help="Base seconds between poll starts for fast gold searches (default: 5).")
    parser.add_argument("--poll", action="store_true", help="Continuously poll feeds at source-specific intervals")
    parser.add_argument("--dashboard", action="store_true", help="Launch the local dashboard web server")
    parser.add_argument("--dashboard-host", default="127.0.0.1", help="Dashboard bind host")
    parser.add_argument("--dashboard-port", type=int, default=8000, help="Dashboard bind port")
    parser.add_argument("--analyze", action="store_true", help="Enable AI sentiment analysis on fetched headlines")
    parser.add_argument("--llm-api-key", default=os.environ.get("LLM_API_KEY") or os.environ.get("GEMINI_API_KEY"), help="LLM API key (set LLM_API_KEY or GEMINI_API_KEY in .env)")
    parser.add_argument("--llm-base-url", default=os.environ.get("LLM_BASE_URL") or "https://generativelanguage.googleapis.com/v1beta", help="LLM base URL (set LLM_BASE_URL in .env)")
    parser.add_argument("--llm-model", default=os.environ.get("LLM_MODELS") or os.environ.get("GEMINI_MODELS", ""), help="Comma-separated model IDs (set LLM_MODELS in .env)")
    return parser.parse_args()


def _poll_wait_seconds(cycle_elapsed: float, poll_interval: float, next_feed_attempt: float | None, now: float) -> float:
    wait_for = max(0.0, poll_interval - cycle_elapsed)
    if next_feed_attempt is not None:
        wait_for = min(wait_for, max(0.0, next_feed_attempt - now))
    return wait_for


def _parse_rss_date(value: str | None) -> int:
    if not value:
        return 0
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except (TypeError, ValueError, OverflowError):
            return 0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp())


def _strip_html(value: str | None) -> str:
    text = re.sub(r"<[^>]+>", " ", value or "")
    return re.sub(r"\s+", " ", html_module.unescape(text)).strip()


def _xml_name(element: ET.Element) -> str:
    return element.tag.rsplit("}", 1)[-1].lower()


def _xml_text(element: ET.Element, names: set[str]) -> str:
    for child in element.iter():
        if _xml_name(child) in names:
            value = " ".join(part.strip() for part in child.itertext() if part.strip())
            if value:
                return value
    return ""


def _canonical_story_id(provider_id: str, guid: str, link: str) -> str:
    parsed = urlsplit(link.strip())
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        query = urlencode(sorted(
            (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
            if not key.lower().startswith("utm_") and key.lower() not in _TRACKING_PARAMS
        ))
        identity = urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path.rstrip("/"), query, ""))
    else:
        identity = f"{provider_id}:{guid}"
    return "news:" + hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]


def _parse_rss_feed(feed_xml: str, provider: dict[str, str]) -> list[dict]:
    try:
        root = ET.fromstring(feed_xml)
    except ET.ParseError:
        return []

    items: list[dict] = []
    for entry in (element for element in root.iter() if _xml_name(element) in {"item", "entry"}):
        title = _xml_text(entry, {"title"}).strip()
        link = ""
        for child in entry:
            if _xml_name(child) == "link":
                link = (child.attrib.get("href") or (child.text or "")).strip()
                if link and child.attrib.get("rel", "alternate") == "alternate":
                    break
        description = _xml_text(entry, {"description", "summary", "content"})
        guid = (_xml_text(entry, {"guid", "id"}) or link or title).strip()
        if not title:
            continue
        if not link:
            link = guid
        published_text = _xml_text(entry, {"pubdate", "published", "updated", "date"})
        items.append({
            "id": _canonical_story_id(provider["id"], guid, link),
            "title": title,
            "description": _strip_html(description),
            "published": _parse_rss_date(published_text),
            "urgency": 0,
            "permission": "provider",
            "story_path": link,
            "link": link,
            "provider": {"id": provider["id"], "name": provider["name"], "logo_id": provider.get("logo_id", "")},
        })
    return items


def _rss_sources(args: argparse.Namespace) -> list[dict[str, Any]]:
    providers = (
        [{"id": urlsplit(url).netloc or "custom", "name": urlsplit(url).netloc or "Custom RSS",
          "topic": url, "url": url, "poll_seconds": args.poll_interval, "relevance": "all"}
         for url in args.providers]
        if args.providers else DEFAULT_RSS_PROVIDERS
    )
    sources = []
    for provider in providers:
        source = dict(provider)
        source["poll_seconds"] = max(float(source.get("poll_seconds", args.poll_interval)), args.poll_interval)
        source["feed_key"] = hashlib.sha256(f"{source['id']}|{source['url']}".encode("utf-8")).hexdigest()[:24]
        sources.append(source)
    return sources


def _whole_word(text: str, term: str) -> bool:
    return re.search(rf"(?<![a-z0-9]){re.escape(term)}(?![a-z0-9])", text) is not None


def _is_gold_relevant(item: dict[str, Any], relevance: str) -> bool:
    text = f"{item.get('title', '')} {item.get('description', '')}".lower()
    ticker_terms = {"xauusd", "gdx", "gld", "iau"}
    has_gold = any(
        (_whole_word(text, term) if term in ticker_terms else term in text)
        for term in _GOLD_TERMS if term not in {"gdx", "gld", "iau"}
    )
    has_investment_context = any(
        _whole_word(text, term) for term in ("etf", "fund", "shares", "miners", "mining")
    )
    has_gold = has_gold or (
        has_investment_context and any(_whole_word(text, term) for term in ("gdx", "gld", "iau"))
    )
    has_macro = any((_whole_word(text, term) if term in {"dxy", "cpi", "fomc"} else term in text) for term in _MACRO_TERMS)
    if relevance == "all":
        return True
    if relevance == "gold":
        return has_gold
    if relevance == "gold_or_metals":
        return has_gold or any(term in text for term in ("silver", "platinum", "palladium", "metals futures"))
    has_direct_catalyst = any(
        (_whole_word(text, term) if term in {"fomc", "cpi", "pce", "dxy"} else term in text)
        for term in _DIRECT_GOLD_CATALYSTS
    )
    if relevance == "macro":
        return has_gold or has_direct_catalyst
    if relevance == "gold_or_macro":
        # Broad geopolitics/sanctions terms alone create noisy matches; require
        # an explicit gold connection unless the story concerns a direct macro driver.
        return has_gold or has_direct_catalyst
    return has_gold or has_macro


def _feed_ttl(feed_xml: str) -> float | None:
    try:
        root = ET.fromstring(feed_xml)
    except ET.ParseError:
        return None
    for element in root.iter():
        if _xml_name(element) == "ttl" and (element.text or "").strip():
            try:
                return max(0.0, float(element.text.strip()) * 60.0)
            except ValueError:
                return None
    return None


def _cache_until(headers: Any, now: float, minimum_seconds: float) -> float:
    due = now + minimum_seconds
    max_age = re.search(r"(?:^|,)\s*max-age=(\d+)", headers.get("Cache-Control", ""), re.I)
    if max_age:
        try:
            age = int(headers.get("Age", "0"))
            due = max(due, now + max(0, int(max_age.group(1)) - age))
        except (TypeError, ValueError):
            due = max(due, now + int(max_age.group(1)))
    expires = headers.get("Expires")
    if expires:
        try:
            due = max(due, parsedate_to_datetime(expires).timestamp())
        except (TypeError, ValueError, OverflowError):
            pass
    return due


def _retry_after(headers: Any, now: float) -> float | None:
    value = headers.get("Retry-After")
    if not value:
        return None
    try:
        return now + max(0.0, float(value.strip()))
    except (AttributeError, TypeError, ValueError):
        try:
            retry_at = parsedate_to_datetime(value).timestamp()
            return max(now, retry_at)
        except (TypeError, ValueError, OverflowError):
            return None


def _normalize_item(item: dict) -> dict:
    return {
        "id": item["id"],
        "title": item["title"],
        "description": item.get("description") or "",
        "published": int(item["published"]),
        "urgency": int(item.get("urgency", 0)),
        "permission": item.get("permission", "provider"),
        "story_path": str(item["story_path"]),
        "link": str(item.get("link")) if item.get("link") is not None else None,
        "provider": {
            "id": item["provider"]["id"],
            "name": item["provider"]["name"],
            "logo_id": item["provider"].get("logo_id", ""),
        },
        "related_symbols": json.dumps([], default=str),
    }


def _fetch_one_feed(
    client: httpx.Client,
    feed: dict[str, Any],
    db: SQLiteStore | None,
    *,
    now: float,
    poll_interval: float,
    max_attempts: int,
) -> dict:
    previous = db.get_feed_status(feed["feed_key"]) if db else None
    if previous and previous.get("next_attempt") and now < previous["next_attempt"]:
        return {"feed": feed, "items": [], "success": False, "skipped": True, "error": previous.get("error")}

    headers = {"Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.5"}
    if previous:
        if previous.get("etag"):
            headers["If-None-Match"] = previous["etag"]
        if previous.get("last_modified"):
            headers["If-Modified-Since"] = previous["last_modified"]

    error = None
    response = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = client.get(feed["url"], headers=headers)
            if response.status_code == 304:
                body = (previous or {}).get("body") or ""
                items = _parse_rss_feed(body, feed)
            else:
                response.raise_for_status()
                body = response.text
                ET.fromstring(body)
                items = _parse_rss_feed(body, feed)
            if feed.get("relevance") != "all":
                items = [item for item in items if _is_gold_relevant(item, feed.get("relevance", "gold_or_macro"))]
            ttl = _feed_ttl(body)
            interval = max(poll_interval, float(feed.get("poll_seconds", poll_interval)), ttl or 0.0)
            fetched_at = time.time()
            next_fetch = _cache_until(response.headers, fetched_at, interval)
            if db:
                db.record_feed_result(
                    feed, now=fetched_at, poll_interval=interval, success=True,
                    etag=response.headers.get("ETag"),
                    last_modified=response.headers.get("Last-Modified"),
                    body=body or None, cache_until=next_fetch,
                )
            return {"feed": feed, "items": items, "success": True, "skipped": False, "error": None}
        except (httpx.HTTPError, ET.ParseError, ValueError) as exc:
            error = str(exc)
            if attempt < max_attempts:
                time.sleep(attempt)

    if db:
        previous_failures = int((previous or {}).get("consecutive_failures", 0))
        base = max(poll_interval, float(feed.get("poll_seconds", poll_interval)))
        failed_at = time.time()
        backoff = min(base * (2 ** previous_failures), 300.0)
        retry_after = _retry_after(response.headers, failed_at) if response is not None else None
        db.record_feed_result(
            feed, now=failed_at, poll_interval=poll_interval, success=False, error=error,
            retry_at=max(failed_at + backoff, retry_after or 0.0),
        )
    print(f"Warning: failed to fetch RSS source {feed.get('topic') or feed['name']}: {error}", file=sys.stderr)
    return {"feed": feed, "items": [], "success": False, "skipped": False, "error": error}


def _fetch_feed_payload(
    args: argparse.Namespace,
    *,
    db: SQLiteStore | None = None,
    max_attempts: int = 2,
    timeout: float = 15.0,
    max_workers: int = 10,
) -> dict:
    sources = _rss_sources(args)
    if db:
        db.ensure_feeds(sources)
        ready_ids = db.get_waiting_feed_ids(time.time())
        ready_sources = [source for source in sources if source["feed_key"] in ready_ids]
    else:
        ready_sources = sources

    results = []
    if ready_sources:
        with httpx.Client(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": "GoldMarketNews/1.0 (+local personal RSS monitor)"},
        ) as client:
            with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(ready_sources)))) as executor:
                futures = [executor.submit(
                    _fetch_one_feed, client, source, db, now=time.time(),
                    poll_interval=args.poll_interval, max_attempts=max_attempts,
                ) for source in ready_sources]
                results = [future.result() for future in as_completed(futures)]

    all_items = [item for result in results for item in result["items"]]
    statuses = {result["feed"]["feed_key"]: result for result in results}
    statuses.update({
        source["feed_key"]: {
            "feed": source, "items": [], "success": False, "skipped": True,
            "error": (db.get_feed_status(source["feed_key"]) or {}).get("error") if db else None,
        }
        for source in sources if source["feed_key"] not in statuses
    })
    results = list(statuses.values())
    return {
        "items": all_items,
        "feed_results": results,
        "successful_feeds": sum(result["success"] for result in results),
        "all_feeds_ok": bool(results) and all(result["success"] for result in results),
        "feed_statuses": statuses,
    }


def _run_sentiment_analysis(db: SQLiteStore, args: argparse.Namespace) -> None:
    unanalyzed = db.fetch_unanalyzed(limit=20)
    if not unanalyzed:
        print("No new headlines to analyze.")
        return

    buy = sell = neutral = 0
    for i in range(0, len(unanalyzed), BATCH_SIZE):
        batch = unanalyzed[i : i + BATCH_SIZE]
        results = analyze_sentiment(batch, api_key=args.llm_api_key, base_url=args.llm_base_url, model=args.llm_model)
        if i + BATCH_SIZE < len(unanalyzed):
            time.sleep(0.5)
        for item in batch:
            result = results.get(item["id"])
            if result:
                db.update_sentiment(item["id"], result["sentiment"], result["reasoning"], result.get("intensity", "medium"))
                if result["sentiment"] == "buy": buy += 1
                elif result["sentiment"] == "sell": sell += 1
                else: neutral += 1
    total = buy + sell + neutral
    if total:
        print(f"Analyzed {total} headlines (buy={buy}, sell={sell}, neutral={neutral})")


def _run_event_analysis(db: SQLiteStore, args: argparse.Namespace) -> None:
    events = fetch_events()
    now = time.time()
    upcoming = [event for event in events if event.get("time") is not None and now < event["time"] <= now + 86400]
    for ev in upcoming:
        event_key = f"{ev['id']}|{ev['currency']}|{ev['date']}"
        db.seed_event(
            event_key=event_key, event_name=ev["event"], currency=ev["currency"],
            country=ev["country"], event_time=ev["time"], impact=ev["impact"],
            forecast=ev.get("forecast", ""), previous=ev.get("previous", ""),
        )
    unanalyzed = db.fetch_unanalyzed_events(now)
    buy = sell = neutral = 0
    for i, ev in enumerate(unanalyzed):
        result = analyze_event_impact(ev, api_key=args.llm_api_key, base_url=args.llm_base_url, model=args.llm_model)
        if result:
            db.upsert_event_analysis(
                event_key=ev["event_key"], event_name=ev["event_name"], currency=ev["currency"],
                country=ev["country"], event_time=ev["event_time"], impact=ev["impact"],
                forecast=ev["forecast"], previous=ev["previous"], sentiment=result["sentiment"],
                reasoning=result["reasoning"],
            )
            if result["sentiment"] == "buy": buy += 1
            elif result["sentiment"] == "sell": sell += 1
            else: neutral += 1
        if i < len(unanalyzed) - 1: time.sleep(0.5)
    total = buy + sell + neutral
    if total:
        print(f"Analyzed {total} economic events (buy={buy}, sell={sell}, neutral={neutral})")


def _fetch_and_store(args: argparse.Namespace) -> None:
    db = SQLiteStore(args.db_path)
    payload = _fetch_feed_payload(args, db=db)
    items = payload.get("items", [])
    normalized_by_id = {item["id"]: _normalize_item(item) for item in items}
    existing = db.existing_item_ids(list(normalized_by_id))
    normalized = [item for item_id, item in normalized_by_id.items() if item_id not in existing]
    inserted = db.upsert_batch(normalized)
    db.prune(keep=1000)
    if payload["successful_feeds"]:
        db.record_news_success(time.time())
    print(f"Fetched {len(items)} stories; {len(normalized)} new unique stories")
    print(f"Stored/updated {inserted} rows in SQLite database: {Path(args.db_path).resolve()}")
    print(f"Total rows now in DB: {db.count()}")
    if getattr(args, "analyze", False) and args.llm_api_key:
        _run_sentiment_analysis(db, args)


def main() -> None:
    args = parse_args()
    print("Fetching economic events from metalsmine...")
    try:
        events = fetch_events()
        print(f"Loaded {len(events)} economic events.")
    except Exception as exc:
        print(f"Warning: could not fetch economic events: {exc}", file=sys.stderr)

    if args.dashboard:
        global _DASHBOARD_SERVER
        store = SQLiteStore(args.db_path)
        store.ensure_feeds(_rss_sources(args))
        _DASHBOARD_SERVER = start_dashboard_server(
            args.db_path, args.dashboard_host, args.dashboard_port,
            poll_interval=args.poll_interval, poller_enabled=args.poll,
        )
        print(f"Dashboard running at http://{args.dashboard_host}:{args.dashboard_port}")

    if args.poll:
        last_events_fetch = time.time()
        last_event_analysis = 0.0
        print(f"Polling gold search feeds every {args.poll_interval:g}s; publisher TTLs and backoff control slower sources.")
        try:
            while True:
                cycle_started = time.monotonic()
                now = time.time()
                if _DASHBOARD_SERVER is not None:
                    _DASHBOARD_SERVER.set_poll_started(now)
                if now - last_events_fetch >= 3600:
                    try:
                        fetch_events()
                    except Exception as exc:
                        print(f"Warning: could not refresh events: {exc}", file=sys.stderr)
                    finally:
                        last_events_fetch = now
                if getattr(args, "analyze", False) and args.llm_api_key and now - last_event_analysis >= 10:
                    try:
                        _run_event_analysis(SQLiteStore(args.db_path), args)
                    except Exception as exc:
                        print(f"Warning: event analysis failed: {exc}", file=sys.stderr)
                    last_event_analysis = now
                try:
                    _fetch_and_store(args)
                except Exception as exc:
                    print(f"Warning: feed refresh failed; retrying: {exc}", file=sys.stderr)
                elapsed = time.monotonic() - cycle_started
                active_feed_keys = [feed["feed_key"] for feed in _rss_sources(args)]
                next_feed = SQLiteStore(args.db_path).next_feed_attempt(active_feed_keys)
                wait_for = _poll_wait_seconds(elapsed, args.poll_interval, next_feed, time.time())
                # A calendar outage must never delay the news polling cadence.
                time.sleep(wait_for)
        except KeyboardInterrupt:
            print("\nStopping polling loop.")
        return

    if args.dashboard:
        print("Dashboard is running. Press Ctrl+C to stop.")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nStopping dashboard.")
        return

    try:
        _fetch_and_store(args)
    except Exception as exc:
        print(f"Error: failed to update RSS news: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
