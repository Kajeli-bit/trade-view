import json
import sqlite3
import tempfile
import time
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.request import urlopen

import httpx

from tradingview_app import events
from tradingview_app.cli import (
    DEFAULT_RSS_PROVIDERS,
    _cache_until,
    _feed_ttl,
    _fetch_and_store,
    _fetch_feed_payload,
    _is_gold_relevant,
    _parse_rss_feed,
    _retry_after,
    _rss_sources,
)
from tradingview_app.dashboard import start_dashboard_server
from tradingview_app.db import SQLiteStore


def _make_args(**overrides):
    defaults = dict(
        db_path="tradingview.db",
        limit=0,
        providers=None,
        poll=False,
        poll_interval=5.0,
        dashboard=False,
        dashboard_host="127.0.0.1",
        dashboard_port=8000,
        analyze=False,
        llm_api_key=None,
        llm_base_url="https://example.invalid/v1beta",
        llm_model="",
    )
    defaults.update(overrides)
    return Namespace(**defaults)


def _item(item_id, title, published, *, description="", provider_name="Google News"):
    return {
        "id": item_id,
        "title": title,
        "description": description,
        "published": published,
        "urgency": 0,
        "permission": "provider",
        "story_path": f"https://example.test/{item_id}",
        "link": f"https://example.test/{item_id}",
        "provider": {"id": "google-news", "name": provider_name, "logo_id": ""},
        "related_symbols": "[]",
    }


class RSSFeedTests(unittest.TestCase):
    def test_default_sources_mix_gold_search_with_official_macro_publishers(self):
        sources = _rss_sources(_make_args())
        self.assertEqual(len(sources), len(DEFAULT_RSS_PROVIDERS))
        source_ids = {source["id"] for source in sources}
        self.assertTrue({"google-news", "federal-reserve", "bls", "bea", "ecb", "cnbc"} <= source_ids)
        google = [source for source in sources if source["id"] == "google-news"]
        self.assertEqual(len(google), 4)
        self.assertTrue(all(source["poll_seconds"] == 5 for source in google))
        self.assertTrue(all(source["feed_key"] for source in sources))
        self.assertTrue(all(source["url"].startswith("https://") for source in sources))
        bea = next(source for source in sources if source["id"] == "bea")
        cnbc = next(source for source in sources if source["id"] == "cnbc")
        self.assertEqual(bea["poll_seconds"], 1020)
        self.assertEqual(cnbc["poll_seconds"], 3600)

    def test_user_poll_interval_is_floor_for_each_source(self):
        sources = _rss_sources(_make_args(poll_interval=45))
        self.assertTrue(all(source["poll_seconds"] >= 45 for source in sources))

    def test_atom_parser_reads_namespace_iso_dates_and_canonical_story_identity(self):
        first = '''<feed xmlns="http://www.w3.org/2005/Atom"><entry><id>tag:example.test,2026:1</id><title>Gold futures rally</title><link rel="alternate" href="https://example.test/gold?utm_source=rss"/><summary>Fed signals gold market</summary><published>2026-10-28T14:05:00Z</published></entry></feed>'''
        second = first.replace("?utm_source=rss", "")
        parsed = _parse_rss_feed(first, {"id": "publisher", "name": "Publisher"})
        parsed_again = _parse_rss_feed(second, {"id": "other", "name": "Other"})
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["title"], "Gold futures rally")
        self.assertEqual(parsed[0]["published"], 1793196300)
        self.assertEqual(parsed[0]["id"], parsed_again[0]["id"])

    def test_market_relevance_filter_keeps_gold_catalysts_not_noise(self):
        self.assertTrue(_is_gold_relevant({"title": "Fed rate cut lifts gold", "description": ""}, "gold_or_macro"))
        self.assertFalse(_is_gold_relevant({"title": "Fed comments on unrelated policy", "description": ""}, "gold"))
        self.assertFalse(_is_gold_relevant({"title": "UK sets out fiscal devolution plan for economic growth", "description": ""}, "gold_or_macro"))
        self.assertFalse(_is_gold_relevant({"title": "Vintage Roamer Swiss Mens Manual Watch Gld Blk", "description": ""}, "gold_or_macro"))
        self.assertTrue(_is_gold_relevant({"title": "GLD ETF sees strong inflows", "description": "Gold ETF demand rises"}, "gold_or_macro"))
        self.assertTrue(_is_gold_relevant({"title": "Gold rises as USD weakens", "description": ""}, "gold_or_macro"))
        self.assertTrue(_is_gold_relevant({"title": "FOMC report", "description": ""}, "macro"))
        self.assertTrue(_is_gold_relevant({"title": "CPI report released", "description": ""}, "macro"))
        self.assertFalse(_is_gold_relevant({"title": "Celebrity news", "description": ""}, "macro"))

    def test_publisher_ttl_and_http_cache_headers_set_minimum_next_fetch(self):
        self.assertEqual(_feed_ttl("<rss><channel><ttl>15</ttl></channel></rss>"), 900)
        self.assertEqual(_cache_until({"Cache-Control": "public, max-age=60", "Age": "10"}, 100, 5), 150)
        self.assertEqual(_retry_after({"Retry-After": "30"}, 100), 130)
        self.assertEqual(_retry_after({"Retry-After": "invalid"}, 100), None)

    def test_rss_source_key_is_stable_and_url_specific(self):
        first = _rss_sources(_make_args(providers=["https://example.test/feed"]))[0]
        same = _rss_sources(_make_args(providers=["https://example.test/feed"]))[0]
        other = _rss_sources(_make_args(providers=["https://example.test/other"]))[0]
        self.assertEqual(first["feed_key"], same["feed_key"])
        self.assertNotEqual(first["feed_key"], other["feed_key"])

    @patch("tradingview_app.cli.fetch_finnhub", side_effect=AssertionError("must not call Finnhub without a key"))
    @patch("tradingview_app.cli.httpx.Client")
    @patch("tradingview_app.cli.time.sleep")
    def test_fetch_retries_and_does_not_call_optional_provider(self, mock_sleep, mock_client_cls, _mock_finnhub):
        args = _make_args(providers=["https://example.test/feed"])
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.raise_for_status.return_value = None
        mock_response.text = "<rss><channel><item><title>Example</title><link>https://example.com</link><guid>1</guid><pubDate>Thu, 01 Jan 1970 00:00:00 GMT</pubDate></item></channel></rss>"
        client = MagicMock()
        client.get.side_effect = [httpx.ConnectTimeout("timed out"), mock_response]
        client.__enter__ = MagicMock(return_value=client)
        client.__exit__ = MagicMock(return_value=False)
        mock_client_cls.return_value = client
        with patch.dict("os.environ", {"FINNHUB_API_KEY": ""}):
            payload = _fetch_feed_payload(args)
        self.assertEqual(len(payload["items"]), 1)
        self.assertEqual(payload["successful_feeds"], 1)
        self.assertEqual(client.get.call_count, 2)
        mock_sleep.assert_called_once_with(1)

    @patch("tradingview_app.cli.httpx.Client")
    @patch("tradingview_app.cli.time.sleep")
    def test_failed_feed_returns_error_without_blocking_other_feeds(self, mock_sleep, mock_client_cls):
        args = _make_args(providers=["https://example.test/bad", "https://example.test/good"])
        response = MagicMock(status_code=200, headers={}, text="<rss><channel/></rss>")
        response.raise_for_status.return_value = None
        client = MagicMock()
        client.get.side_effect = [httpx.ConnectError("down"), response]
        client.__enter__ = MagicMock(return_value=client)
        client.__exit__ = MagicMock(return_value=False)
        mock_client_cls.return_value = client
        with patch.dict("os.environ", {"FINNHUB_API_KEY": ""}):
            payload = _fetch_feed_payload(args, max_attempts=1, max_workers=1)
        self.assertEqual(payload["successful_feeds"], 1)
        self.assertFalse(payload["all_feeds_ok"])
        self.assertEqual(len(payload["feed_results"]), 2)
        self.assertEqual(mock_sleep.call_count, 0)

    @patch("tradingview_app.cli.httpx.Client")
    def test_backed_off_feed_is_skipped_until_retry_time(self, mock_client_cls):
        args = _make_args(providers=["https://example.test/feed"])
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            feed = _rss_sources(args)[0]
            store.ensure_feeds([feed])
            now = time.time()
            store.record_feed_result(feed, now=now, poll_interval=30, success=False, error="503")
            with patch("tradingview_app.cli.time.time", return_value=now), patch.dict("os.environ", {"FINNHUB_API_KEY": ""}):
                payload = _fetch_feed_payload(args, db=store)
            self.assertEqual(payload["feed_results"][0]["skipped"], True)
            mock_client_cls.assert_not_called()

    @patch("tradingview_app.cli.httpx.Client")
    def test_conditional_304_reuses_cached_body_items(self, mock_client_cls):
        args = _make_args(providers=["https://example.test/feed"])
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            feed = _rss_sources(args)[0]
            body = '<rss><channel><item><title>Gold ETF buying</title><link>https://example.test/story?utm_source=rss</link><guid>1</guid><pubDate>Wed, 28 Oct 2026 12:00:00 GMT</pubDate></item></channel></rss>'
            store.ensure_feeds([feed])
            store.record_feed_result(feed, now=10, poll_interval=5, success=True, etag='"abc"', body=body, cache_until=10)
            response = MagicMock(status_code=304, headers={})
            client = MagicMock()
            client.get.return_value = response
            client.__enter__ = MagicMock(return_value=client)
            client.__exit__ = MagicMock(return_value=False)
            mock_client_cls.return_value = client
            with patch.dict("os.environ", {"FINNHUB_API_KEY": ""}):
                payload = _fetch_feed_payload(args, db=store, max_attempts=1)
            self.assertEqual(len(payload["items"]), 1)
            self.assertEqual(payload["items"][0]["title"], "Gold ETF buying")
            self.assertEqual(client.get.call_args.kwargs["headers"]["If-None-Match"], '"abc"')

    @patch("tradingview_app.cli.httpx.Client")
    def test_conditional_request_uses_not_modified_as_success(self, mock_client_cls):
        args = _make_args(providers=["https://example.test/feed"])
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            feed = _rss_sources(args)[0]
            store.ensure_feeds([feed])
            store.record_feed_result(feed, now=10, poll_interval=3, success=True, etag='"abc"')
            response = MagicMock(status_code=304, headers={})
            client = MagicMock()
            client.get.return_value = response
            client.__enter__ = MagicMock(return_value=client)
            client.__exit__ = MagicMock(return_value=False)
            mock_client_cls.return_value = client
            with patch.dict("os.environ", {"FINNHUB_API_KEY": ""}):
                payload = _fetch_feed_payload(args, db=store, max_attempts=1)
            self.assertEqual(payload["successful_feeds"], 1)
            self.assertEqual(payload["items"], [])
            self.assertEqual(client.get.call_args.kwargs["headers"]["If-None-Match"], '"abc"')

    def test_parse_rss_feed_extracts_clean_description_and_skips_malformed_xml(self):
        provider = {"id": "google-news", "name": "Google News"}
        feed_xml = """
        <rss><channel>
          <item>
            <title>Gold jumps on Fed hopes</title>
            <link>https://example.com/1</link>
            <guid>g1</guid>
            <description>&lt;p&gt;Gold prices &amp; surged on rate-cut bets.&lt;/p&gt;</description>
            <pubDate>Thu, 01 Jan 1970 00:00:00 GMT</pubDate>
          </item>
        </channel></rss>
        """
        items = _parse_rss_feed(feed_xml, provider)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["description"], "Gold prices & surged on rate-cut bets.")
        self.assertEqual(items[0]["title"], "Gold jumps on Fed hopes")
        self.assertEqual(_parse_rss_feed("<rss>", provider), [])

    @patch("tradingview_app.cli._fetch_feed_payload")
    def test_fetch_store_accepts_older_late_arrival_and_deduplicates(self, mock_fetch):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "news.db"
            store = SQLiteStore(db_path)
            store.upsert_batch([_item("newer", "Recent", 200)])
            old_item = {
                "id": "late-old", "title": "Late-arriving old inflation report", "description": "",
                "published": 100, "urgency": 0, "permission": "provider",
                "story_path": "https://example.test/late-old", "link": "https://example.test/late-old",
                "provider": {"id": "google-news", "name": "Google News", "logo_id": ""},
            }
            mock_fetch.return_value = {
                "items": [old_item, old_item], "successful_feeds": 1,
                "all_feeds_ok": True, "feed_results": [],
            }
            _fetch_and_store(_make_args(db_path=str(db_path)))
            result = store.search_news("inflation")
            self.assertEqual(result["total"], 1)
            self.assertEqual(store.count(), 2)


class DatabaseTests(unittest.TestCase):
    def test_upsert_search_pagination_and_like_wildcards_are_literal(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            store.upsert_batch([
                _item("a", "Gold inflation outlook", 300, description="CPI rises"),
                _item("b", "Fed holds rates", 200, description="No change"),
                _item("c", "100% gold", 100),
            ])
            store.upsert_batch([_item("a", "Gold inflation revised", 300)])
            result = store.search_news("inflation", offset=0, limit=1)
            self.assertEqual(result["total"], 1)
            self.assertEqual(result["items"][0]["id"], "a")
            self.assertEqual(store.search_news("%")["total"], 1)
            self.assertEqual(store.search_news("", offset=1, limit=1)["items"][0]["id"], "b")
            self.assertEqual(store.count(), 3)

    def test_prune_keeps_newest_one_thousand_stories(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            store.upsert_batch([_item(f"id-{index}", f"Headline {index}", index) for index in range(1005)])
            self.assertEqual(store.prune(), 5)
            self.assertEqual(store.count(), 1000)
            self.assertEqual(store.search_news(limit=1)["items"][0]["id"], "id-1004")

    def test_migrates_legacy_table_without_losing_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "legacy.db"
            conn = sqlite3.connect(db_path)
            try:
                conn.execute("""CREATE TABLE news_items (
                    id TEXT PRIMARY KEY, title TEXT NOT NULL, published INTEGER NOT NULL,
                    urgency INTEGER NOT NULL, permission TEXT NOT NULL, story_path TEXT NOT NULL,
                    link TEXT, provider_id TEXT NOT NULL, provider_name TEXT NOT NULL,
                    provider_logo_id TEXT NOT NULL, related_symbols TEXT,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)""")
                conn.execute("INSERT INTO news_items(id,title,published,urgency,permission,story_path,provider_id,provider_name,provider_logo_id) VALUES ('legacy','Saved',1,0,'provider','x','p','P','')")
                conn.commit()
            finally:
                conn.close()
            store = SQLiteStore(db_path)
            self.assertEqual(store.search_news("Saved")["total"], 1)
            self.assertEqual(store.fetch_recent()[0]["description"], "")
            del store

    def test_status_handles_legacy_feed_rows_without_poll_interval(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            feed = _rss_sources(_make_args(providers=["https://old.example/feed"]))[0]
            store.ensure_feeds([feed])
            conn = sqlite3.connect(store.db_path)
            try:
                conn.execute("UPDATE feed_status SET poll_seconds=NULL WHERE feed_key=?", (feed["feed_key"],))
                conn.commit()
            finally:
                conn.close()
            status = store.news_status(now=100, poll_interval=5, event_status={"state": "ok"})
            self.assertEqual(status["fastest_poll_seconds"], 5)
            self.assertEqual(status["feeds"][0]["poll_seconds"], 5)

    def test_ensure_feeds_prunes_retired_source_status_only(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            retired = _rss_sources(_make_args(providers=["https://old.example/feed"]))[0]
            active = _rss_sources(_make_args(providers=["https://active.example/feed"]))[0]
            store.ensure_feeds([retired])
            store.upsert_batch([_item("saved", "Gold remains stored", 1)])
            store.ensure_feeds([active])
            self.assertEqual([row["url"] for row in store.get_feed_statuses()], [active["url"]])
            self.assertEqual(store.count(), 1)

    def test_next_feed_attempt_can_be_scoped_to_current_configured_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            old_feed = _rss_sources(_make_args(providers=["https://old.example/feed"]))[0]
            active_feed = _rss_sources(_make_args(providers=["https://active.example/feed"]))[0]
            store.ensure_feeds([old_feed, active_feed])
            store.record_feed_result(old_feed, now=100, poll_interval=1000, success=True)
            store.record_feed_result(active_feed, now=100, poll_interval=30, success=True)
            self.assertEqual(store.next_feed_attempt([active_feed["feed_key"]]), 130)

    def test_feed_error_backoff_and_status_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "news.db")
            feed = _rss_sources(_make_args(providers=["https://example.test/feed"]))[0]
            store.ensure_feeds([feed])
            store.record_feed_result(feed, now=100, poll_interval=3, success=False, error="503")
            status = store.news_status(now=101, poll_interval=3, event_status={"state": "ok"})
            self.assertEqual(status["feeds"][0]["state"], "error")
            self.assertEqual(status["feeds"][0]["next_attempt"], 103)
            self.assertEqual(status["state"], "error")
            store.record_feed_result(feed, now=104, poll_interval=3, success=True)
            store.record_news_success(104)
            status = store.news_status(now=105, poll_interval=3, event_status={"state": "ok"})
            self.assertEqual(status["state"], "healthy")
            self.assertEqual(status["feeds"][0]["consecutive_failures"], 0)


class EventTests(unittest.TestCase):
    def setUp(self):
        self.original = (events._cache, events._cache_ts, dict(events._event_state), events._event_failures, events._event_retry_after)
        events._cache = []
        events._cache_ts = 0
        events._event_state.update(state="waiting", last_attempt=None, last_success=None, error=None, count=0)
        events._event_failures = 0
        events._event_retry_after = 0

    def tearDown(self):
        events._cache, events._cache_ts, state, events._event_failures, events._event_retry_after = self.original
        events._event_state.clear()
        events._event_state.update(state)

    @patch("tradingview_app.events.httpx.get")
    def test_calendar_api_error_is_exposed_and_respects_retry_after(self, mock_get):
        response = MagicMock(headers={"Retry-After": "120"})
        mock_get.side_effect = httpx.HTTPStatusError("429 Too Many Requests", request=MagicMock(), response=response)
        now = time.time()
        with patch("tradingview_app.events.time.time", return_value=now):
            result = events.fetch_events()
            status = events.event_status()
            self.assertEqual(result, [])
            self.assertEqual(status["state"], "error")
            self.assertIn("429", status["error"])
            self.assertEqual(status["retry_after"], now + 120)
            self.assertEqual(events.fetch_events(), [])
        self.assertEqual(mock_get.call_count, 1)

    @patch("tradingview_app.events.httpx.get")
    def test_finance_calendar_normalizes_filters_sorts_caches_and_attribution(self, mock_get):
        payload = {
            "attribution": {"terms": "Free for any use with attribution: link to https://www.financecalendar.com", "docs": "https://www.financecalendar.com/api/"},
            "events": [
                {"id": "fomc-next", "series_code": "fomc", "title": "FOMC Rate Decision", "name": "FOMC decision", "country": "US", "impact": "high", "date": "2026-11-04", "release_at_utc": "2026-11-04T19:00:00+00:00", "release_tz": "America/New_York", "time_precision": "minute", "status": "confirmed", "source_url": "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"},
                {"id": "date-only", "series_code": "fomc", "title": "FOMC meeting window", "country": "US", "impact": "high", "date": "2026-11-05", "release_at_utc": None, "release_tz": "America/New_York", "time_precision": "date", "source_url": "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"},
                {"id": "outside", "title": "XYZ policy event", "name": "XYZ policy event", "country": "XYZ", "impact": "high", "date": "2026-11-06"},
            ],
        }
        response = MagicMock(headers={}, text=json.dumps(payload))
        response.json.return_value = payload
        response.raise_for_status.return_value = None
        mock_get.return_value = response
        result = events.fetch_events(max_items=1)
        all_events = events.fetch_events(max_items=10)
        self.assertEqual(len(result), 1)
        self.assertEqual([event["id"] for event in all_events], ["fomc-next", "date-only"])
        self.assertEqual(all_events[0]["currency"], "USD")
        self.assertEqual(all_events[0]["time"], 1793826000)
        self.assertIsNone(all_events[1]["time"])
        self.assertEqual(all_events[1]["date"], "2026-11-05")
        self.assertEqual(all_events[0]["source_url"], "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm")
        self.assertIn("attribution", all_events[0])
        self.assertEqual(events.event_status()["source"], "Finance Calendar")
        self.assertEqual(events.event_status()["state"], "ok")
        self.assertEqual(mock_get.call_count, 1)
        params = mock_get.call_args.kwargs["params"]
        self.assertIn("us-cpi", params["series"])
        self.assertEqual(params["impact"], "high")
        self.assertEqual(params["tz"], "America/New_York")
        self.assertEqual(params["limit"], 100)

    @patch("tradingview_app.events.httpx.get")
    def test_calendar_success_with_empty_events_is_healthy(self, mock_get):
        response = MagicMock(headers={})
        response.json.return_value = {"events": [], "attribution": {}}
        response.raise_for_status.return_value = None
        mock_get.return_value = response
        self.assertEqual(events.fetch_events(), [])
        self.assertEqual(events.event_status()["state"], "ok")
        self.assertEqual(events.event_status()["count"], 0)


class DashboardAPITests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        db_path = Path(self.temp.name) / "news.db"
        self.store = SQLiteStore(db_path)
        self.store.upsert_batch([
            _item("1", "Gold prices surge", 300, description="bullion market"),
            _item("2", "Fed holds rates", 200, description="inflation watch"),
            _item("3", "Mining shares rise", 100),
        ])
        self.server = start_dashboard_server(str(db_path), "127.0.0.1", 0)
        self.base_url = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.close()
        self.temp.cleanup()

    def get_json(self, path):
        with urlopen(self.base_url + path, timeout=3) as response:
            self.assertEqual(response.status, 200)
            return json.loads(response.read())

    def test_news_api_searches_entire_saved_feed_and_paginates(self):
        result = self.get_json("/api/news?q=inflation&limit=12&offset=0")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], "2")
        page = self.get_json("/api/news?limit=1&offset=1")
        self.assertEqual(page["items"][0]["id"], "2")
        self.assertEqual(page["total"], 3)

    @patch("tradingview_app.dashboard.event_status", return_value={"state": "error", "error": "403 Forbidden", "count": 0})
    @patch("tradingview_app.dashboard.fetch_events", return_value=[])
    def test_status_endpoint_reports_calendar_and_poller_state(self, _mock_events, _mock_event_status):
        result = self.get_json("/api/status")
        self.assertEqual(result["state"], "starting")
        self.assertFalse(result["poller_enabled"])
        self.assertEqual(result["events"]["state"], "error")
        self.assertEqual(result["events"]["error"], "403 Forbidden")

    @patch("tradingview_app.dashboard.event_status", return_value={"state": "ok", "source": "Finance Calendar"})
    @patch("tradingview_app.dashboard.fetch_events", return_value=[{"id": "fomc-1", "currency": "USD", "date": "2026-11-04", "time": 1793826000, "event": "FOMC decision", "impact": "high"}])
    def test_events_api_returns_calendar_events_and_required_attribution(self, _mock_events, _mock_status):
        result = self.get_json("/api/events?limit=10")
        self.assertEqual(len(result["events"]), 1)
        self.assertEqual(result["events"][0]["event"], "FOMC decision")
        self.assertEqual(result["attribution"]["source"], "Finance Calendar")
        self.assertIn("https://www.financecalendar.com", result["attribution"]["required_credit"])


if __name__ == "__main__":
    unittest.main()
