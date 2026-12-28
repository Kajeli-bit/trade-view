from __future__ import annotations

import sys
import time
from typing import Any

import httpx

FINNHUB_BASE = "https://finnhub.io/api/v1/news"


def fetch_finnhub(api_key: str, categories: list[str] | None = None) -> list[dict[str, Any]]:
    if not api_key:
        return []

    categories = categories or ["forex"]
    items: list[dict[str, Any]] = []

    transport = httpx.HTTPTransport(local_address="0.0.0.0")
    with httpx.Client(
        transport=transport,
        timeout=15.0,
        follow_redirects=True,
        headers={"User-Agent": "Mozilla/5.0 (compatible; tradingview-rss/1.0)"},
    ) as client:
        for cat in categories:
            try:
                resp = client.get(
                    FINNHUB_BASE,
                    params={"category": cat, "token": api_key},
                )
                resp.raise_for_status()
                data = resp.json()
                if isinstance(data, list):
                    items.extend(data)
            except (httpx.HTTPError, httpx.TimeoutException) as exc:
                print(f"Warning: Finnhub fetch failed for {cat}: {exc}", file=sys.stderr)

    return items


def normalize_finnhub(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    for item in items:
        title = (item.get("headline") or "").strip()
        if not title:
            continue

        link = item.get("url") or ""
        dt = item.get("datetime") or int(time.time())
        if isinstance(dt, str):
            try:
                dt = int(dt)
            except ValueError:
                dt = int(time.time())

        normalized.append({
            "id": f"finnhub:{item.get('id', '')}",
            "title": title,
            "description": (item.get("summary") or "")[:500],
            "published": int(dt),
            "urgency": 0,
            "permission": "provider",
            "story_path": link,
            "link": link,
            "provider": {
                "id": "finnhub",
                "name": item.get("source", "Finnhub"),
                "logo_id": "",
            },
            "related_symbols": "[]",
        })

    return normalized
