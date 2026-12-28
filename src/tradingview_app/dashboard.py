from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from time import time
from urllib.parse import parse_qs, urlparse

from .db import SQLiteStore
from .events import event_status, fetch_events


class DashboardServer(ThreadingHTTPServer):
    def __init__(
        self,
        server_address: tuple[str, int],
        store: SQLiteStore,
        *,
        poll_interval: float = 3.0,
        poller_enabled: bool = False,
    ):
        super().__init__(server_address, NewsDashboardHandler)
        self.store = store
        self.poll_interval = poll_interval
        self.poller_enabled = poller_enabled
        self.last_poll_started: float | None = None
        self._status_lock = Lock()
        self.serve_thread: Thread | None = None

    def start_background(self) -> None:
        self.serve_thread = Thread(target=self.serve_forever, daemon=True)
        self.serve_thread.start()

    def close(self) -> None:
        if self.serve_thread is not None and self.serve_thread.is_alive():
            self.shutdown()
            self.serve_thread.join(timeout=5)
        self.server_close()

    def set_poll_started(self, at: float) -> None:
        with self._status_lock:
            self.last_poll_started = at

    def status(self) -> dict:
        result = self.store.news_status(
            now=time(), poll_interval=self.poll_interval, event_status=event_status()
        )
        result["poller_enabled"] = self.poller_enabled
        result["poll_interval"] = self.poll_interval
        with self._status_lock:
            result["last_poll_started"] = self.last_poll_started
        return result


class NewsDashboardHandler(BaseHTTPRequestHandler):
    def _send_json(self, payload: list[dict] | dict, status: int = 200) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: str, status: int = 200) -> None:
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)

        if parsed.path in ("/", "/index.html"):
            dashboard_html = Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8")
            self._send_html(dashboard_html)
            return

        if parsed.path == "/api/news":
            params = parse_qs(parsed.query)
            query = params.get("q", [""])[0][:200]
            try:
                limit = int(params.get("limit", ["12"])[0])
                offset = int(params.get("offset", ["0"])[0])
            except ValueError:
                limit, offset = 12, 0
            self._send_json(self.server.store.search_news(query, offset=offset, limit=limit))
            return

        if parsed.path == "/api/status":
            self._send_json(self.server.status())
            return

        if parsed.path == "/api/stats":
            self._send_json(self.server.store.stats())
            return

        if parsed.path == "/api/events":
            params = parse_qs(parsed.query)
            limit = 40
            if "limit" in params and params["limit"]:
                try:
                    limit = max(1, int(params["limit"][0]))
                except ValueError:
                    limit = 40
            events = fetch_events(max_items=limit)
            analyses = self.server.store.fetch_event_analyses()
            for ev in events:
                key = f"{ev['id']}|{ev['currency']}|{ev['date']}"
                analysis = analyses.get(key)
                if analysis:
                    for field in ("sentiment", "reasoning"):
                        ev[field] = analysis[field]
            payload = {
                "events": events,
                "attribution": {
                    "source": "Finance Calendar",
                    "url": "https://www.financecalendar.com/",
                    "text": "Calendar data by Finance Calendar",
                    "required_credit": "Free for any use with attribution: link to https://www.financecalendar.com",
                    "api_docs": "https://www.financecalendar.com/api/",
                },
            }
            self._send_json(payload)
            return

        self.send_error(404, "Not Found")

    def log_message(self, format: str, *args: object) -> None:  # noqa: A003
        return


def start_dashboard_server(
    db_path: str,
    host: str,
    port: int,
    *,
    poll_interval: float = 3.0,
    poller_enabled: bool = False,
) -> DashboardServer:
    store = SQLiteStore(db_path)
    server = DashboardServer(
        (host, port), store, poll_interval=poll_interval, poller_enabled=poller_enabled
    )
    server.start_background()
    return server
