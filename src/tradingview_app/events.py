from __future__ import annotations

import json
import re
import sys
import time
from typing import Any

import httpx

_URL = "https://www.metalsmine.com/calendar"
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,*/*",
    "Accept-Language": "en-US,en;q=0.9",
}

# Gold-relevant currencies — only events for these are shown.
_TARGET_CURRENCIES = {"USD", "EUR", "GBP", "JPY", "CNY", "CAD", "AUD", "CHF"}

_cache: list[dict[str, Any]] = []
_cache_ts: float = 0.0
_event_state: dict[str, Any] = {
    "state": "waiting",
    "last_attempt": None,
    "last_success": None,
    "error": None,
    "count": 0,
}
_CACHE_TTL: float = 3600.0  # refresh every hour
_event_retry_after: float = 0.0
_event_failures: int = 0


def event_status() -> dict[str, Any]:
    return {**_event_state, "source": _URL}


def _extract_events_from_page(html: str) -> list[dict[str, Any]]:
    """Extract the days[] array from the embedded calendarComponentStates JS object."""
    # The page has: window.calendarComponentStates[1] = { days: [...], ... };
    # The days array itself is valid JSON. Extract it directly.
    match = re.search(
        r"window\.calendarComponentStates\[\d+\]\s*=\s*\{.*?\"days\"\s*:\s*(\[.*?\])\s*,",
        html,
        re.S,
    )
    if not match:
        # Fallback: try with unquoted key (JS object notation)
        match = re.search(
            r"calendarComponentStates\[\d+\]\s*=\s*\{.*?days\s*:\s*(\[.*?\])\s*,",
            html,
            re.S,
        )
    if not match:
        return []

    try:
        days = json.loads(match.group(1))
    except json.JSONDecodeError:
        return []

    events: list[dict[str, Any]] = []
    for day in days:
        for ev in day.get("events", []):
            events.append(ev)
    return events


def _normalize(raw: dict[str, Any]) -> dict[str, Any] | None:
    name = (raw.get("name") or raw.get("prefixedName") or "").strip()
    if not name:
        return None

    ts = raw.get("dateline")
    if ts is None:
        return None
    if isinstance(ts, str):
        try:
            ts = float(ts)
        except ValueError:
            return None

    currency = (raw.get("currency") or "").strip().upper()
    country = (raw.get("country") or "").strip().upper()
    impact = (raw.get("impactName") or "low").strip().lower()

    forecast = (raw.get("forecast") or "").strip()
    previous = (raw.get("previous") or "").strip()
    actual = (raw.get("actual") or "").strip()

    return {
        "time": float(ts),
        "currency": currency,
        "impact": impact,
        "event": name,
        "country": country,
        "forecast": forecast,
        "previous": previous,
        "actual": actual,
    }


def fetch_events(max_items: int = 40) -> list[dict[str, Any]]:
    global _cache, _cache_ts, _event_retry_after, _event_failures

    now = time.time()
    if _event_state["state"] == "ok" and (now - _cache_ts) < _CACHE_TTL:
        return _cache[:max_items]
    if now < _event_retry_after:
        return _cache[:max_items]

    _event_state["last_attempt"] = now
    try:
        resp = httpx.get(_URL, headers=_HEADERS, timeout=20.0, follow_redirects=True)
        resp.raise_for_status()
    except (httpx.HTTPError, httpx.TimeoutException) as exc:
        _event_failures += 1
        _event_retry_after = now + min(60 * (2 ** (_event_failures - 1)), 1800)
        _event_state.update(state="error", error=str(exc), retry_after=_event_retry_after)
        print(f"Warning: failed to fetch metalsmine calendar: {exc}", file=sys.stderr)
        return _cache[:max_items]

    raw_events = _extract_events_from_page(resp.text)
    if not raw_events:
        error = "Calendar response did not contain a parseable events list."
        _event_failures += 1
        _event_retry_after = now + min(60 * (2 ** (_event_failures - 1)), 1800)
        _event_state.update(state="error", error=error, retry_after=_event_retry_after)
        print(f"Warning: {error}", file=sys.stderr)
        return _cache[:max_items]

    events: list[dict[str, Any]] = []
    for raw in raw_events:
        ev = _normalize(raw)
        if ev is None:
            continue
        # Only gold-relevant currencies
        if ev["currency"] not in _TARGET_CURRENCIES:
            continue
        # Only upcoming events (with 1-hour grace for recently passed)
        if ev["time"] < now - 3600:
            continue
        events.append(ev)

    events.sort(key=lambda e: e["time"])
    _cache = events
    _cache_ts = now
    _event_failures = 0
    _event_retry_after = 0.0
    _event_state.update(state="ok", last_success=now, error=None, count=len(events), retry_after=None)
    return _cache[:max_items]
