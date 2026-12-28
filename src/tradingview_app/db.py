from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


@contextmanager
def _connection(db_path: Path) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            yield conn
    finally:
        conn.close()


class SQLiteStore:
    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _initialize(self) -> None:
        with _connection(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS news_items (
                    id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    description TEXT,
                    published INTEGER NOT NULL,
                    urgency INTEGER NOT NULL,
                    permission TEXT NOT NULL,
                    story_path TEXT NOT NULL,
                    link TEXT,
                    provider_id TEXT NOT NULL,
                    provider_name TEXT NOT NULL,
                    provider_logo_id TEXT NOT NULL,
                    related_symbols TEXT,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            # Migration: older databases predate the description column.
            columns = {row[1] for row in conn.execute("PRAGMA table_info(news_items)")}
            if "description" not in columns:
                conn.execute("ALTER TABLE news_items ADD COLUMN description TEXT")
            if "sentiment" not in columns:
                conn.execute("ALTER TABLE news_items ADD COLUMN sentiment TEXT")
            if "sentiment_reasoning" not in columns:
                conn.execute("ALTER TABLE news_items ADD COLUMN sentiment_reasoning TEXT")
            if "analyzed_at" not in columns:
                conn.execute("ALTER TABLE news_items ADD COLUMN analyzed_at TEXT")
            if "sentiment_intensity" not in columns:
                conn.execute("ALTER TABLE news_items ADD COLUMN sentiment_intensity TEXT")
            conn.commit()

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS feed_status (
                    feed_key TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    url TEXT NOT NULL,
                    last_attempt REAL,
                    last_success REAL,
                    consecutive_failures INTEGER NOT NULL DEFAULT 0,
                    next_attempt REAL,
                    error TEXT,
                    etag TEXT,
                    last_modified TEXT,
                    body TEXT,
                    poll_seconds REAL
                )
                """
            )
            feed_columns = {row[1] for row in conn.execute("PRAGMA table_info(feed_status)")}
            if "body" not in feed_columns:
                conn.execute("ALTER TABLE feed_status ADD COLUMN body TEXT")
            if "poll_seconds" not in feed_columns:
                conn.execute("ALTER TABLE feed_status ADD COLUMN poll_seconds REAL")

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS app_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS event_analysis (
                    event_key TEXT PRIMARY KEY,
                    event_name TEXT NOT NULL,
                    currency TEXT NOT NULL,
                    country TEXT NOT NULL,
                    event_time REAL NOT NULL,
                    impact TEXT,
                    forecast TEXT,
                    previous TEXT,
                    sentiment TEXT,
                    reasoning TEXT,
                    analyzed_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.commit()

    def upsert_batch(self, items: list[dict[str, Any]]) -> int:
        if not items:
            return 0

        with _connection(self.db_path) as conn:
            conn.executemany(
                """
                INSERT INTO news_items (
                    id, title, description, published, urgency, permission, story_path,
                    link, provider_id, provider_name, provider_logo_id, related_symbols
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    title=excluded.title,
                    description=excluded.description,
                    published=excluded.published,
                    urgency=excluded.urgency,
                    permission=excluded.permission,
                    story_path=excluded.story_path,
                    link=excluded.link,
                    provider_id=excluded.provider_id,
                    provider_name=excluded.provider_name,
                    provider_logo_id=excluded.provider_logo_id,
                    related_symbols=excluded.related_symbols,
                    created_at=CURRENT_TIMESTAMP
                """,
                [
                    (
                        item["id"],
                        item["title"],
                        item.get("description"),
                        item["published"],
                        item["urgency"],
                        item["permission"],
                        item["story_path"],
                        item.get("link"),
                        item["provider"]["id"],
                        item["provider"]["name"],
                        item["provider"]["logo_id"],
                        item.get("related_symbols"),
                    )
                    for item in items
                ],
            )
            conn.commit()
            return conn.total_changes

    def fetch_unanalyzed(self, limit: int = 20) -> list[dict[str, Any]]:
        with _connection(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT id, title, description
                FROM news_items
                WHERE sentiment IS NULL
                ORDER BY published DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def update_sentiment(self, item_id: str, sentiment: str, reasoning: str, intensity: str = "medium") -> None:
        with _connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE news_items
                SET sentiment = ?, sentiment_reasoning = ?, sentiment_intensity = ?, analyzed_at = CURRENT_TIMESTAMP
                WHERE id = ?
                """,
                (sentiment, reasoning, intensity, item_id),
            )
            conn.commit()

    def existing_item_ids(self, item_ids: list[str]) -> set[str]:
        if not item_ids:
            return set()
        existing: set[str] = set()
        with _connection(self.db_path) as conn:
            for start in range(0, len(item_ids), 900):
                chunk = item_ids[start : start + 900]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT id FROM news_items WHERE id IN ({placeholders})", chunk
                )
                existing.update(row[0] for row in rows)
        return existing

    def ensure_feeds(self, feeds: list[dict[str, str]]) -> None:
        with _connection(self.db_path) as conn:
            feed_rows = [
                (feed["feed_key"], feed.get("topic") or feed["name"], feed["url"], float(feed.get("poll_seconds", 3)))
                for feed in feeds
            ]
            conn.executemany(
                """
                INSERT INTO feed_status (feed_key, name, url, poll_seconds)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(feed_key) DO UPDATE SET
                    name=excluded.name,
                    url=excluded.url,
                    poll_seconds=excluded.poll_seconds
                """,
                feed_rows,
            )
            active_keys = [row[0] for row in feed_rows]
            if active_keys:
                placeholders = ",".join("?" for _ in active_keys)
                conn.execute(f"DELETE FROM feed_status WHERE feed_key NOT IN ({placeholders})", active_keys)
            else:
                conn.execute("DELETE FROM feed_status")
            conn.commit()

    def get_feed_status(self, feed_key: str) -> dict[str, Any] | None:
        with _connection(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM feed_status WHERE feed_key = ?", (feed_key,)).fetchone()
        return dict(row) if row else None

    def delete_feed_status(self, feed_key: str) -> None:
        with _connection(self.db_path) as conn:
            conn.execute("DELETE FROM feed_status WHERE feed_key = ?", (feed_key,))

    def get_feed_statuses(self) -> list[dict[str, Any]]:
        with _connection(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM feed_status ORDER BY name, feed_key").fetchall()
        return [dict(row) for row in rows]

    def get_waiting_feed_ids(self, now: float) -> set[str]:
        with _connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT feed_key FROM feed_status WHERE next_attempt IS NULL OR next_attempt <= ?",
                (now,),
            ).fetchall()
        return {row[0] for row in rows}

    def next_feed_attempt(self, feed_keys: list[str] | None = None) -> float | None:
        query = "SELECT MIN(next_attempt) FROM feed_status WHERE next_attempt IS NOT NULL"
        parameters: tuple[Any, ...] = ()
        if feed_keys is not None:
            if not feed_keys:
                return None
            placeholders = ",".join("?" for _ in feed_keys)
            query += f" AND feed_key IN ({placeholders})"
            parameters = tuple(feed_keys)
        with _connection(self.db_path) as conn:
            row = conn.execute(query, parameters).fetchone()
        return float(row[0]) if row and row[0] is not None else None

    def record_feed_result(
        self,
        feed: dict[str, str],
        *,
        now: float,
        poll_interval: float,
        success: bool,
        error: str | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
        body: str | None = None,
        cache_until: float | None = None,
        retry_at: float | None = None,
    ) -> None:
        previous = self.get_feed_status(feed["feed_key"]) or {}
        failures = 0 if success else int(previous.get("consecutive_failures") or 0) + 1
        delay = min(poll_interval * (2 ** (failures - 1)), 300.0) if failures else None
        next_attempt = cache_until if success and cache_until is not None else (now + poll_interval if success else (retry_at if retry_at is not None else now + delay))
        with _connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO feed_status (
                    feed_key, name, url, last_attempt, last_success, consecutive_failures,
                    next_attempt, error, etag, last_modified, body, poll_seconds
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(feed_key) DO UPDATE SET
                    name=excluded.name,
                    url=excluded.url,
                    last_attempt=excluded.last_attempt,
                    last_success=CASE WHEN ? THEN excluded.last_success ELSE feed_status.last_success END,
                    consecutive_failures=excluded.consecutive_failures,
                    next_attempt=excluded.next_attempt,
                    error=excluded.error,
                    etag=COALESCE(excluded.etag, feed_status.etag),
                    last_modified=COALESCE(excluded.last_modified, feed_status.last_modified),
                    body=COALESCE(excluded.body, feed_status.body),
                    poll_seconds=COALESCE(excluded.poll_seconds, feed_status.poll_seconds)
                """,
                (
                    feed["feed_key"], feed.get("topic") or feed["name"], feed["url"], now,
                    now if success else previous.get("last_success"), failures,
                    next_attempt, error if not success else None,
                    etag, last_modified, body, float(feed.get("poll_seconds", poll_interval)), int(success),
                ),
            )
            conn.commit()

    def record_news_success(self, at: float) -> None:
        with _connection(self.db_path) as conn:
            conn.execute(
                "INSERT INTO app_state (key, value) VALUES ('last_news_success', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(at),),
            )
            conn.commit()

    def news_status(self, *, now: float, poll_interval: float, event_status: dict[str, Any]) -> dict[str, Any]:
        stale_after = max(poll_interval * 3, 30.0)
        with _connection(self.db_path) as conn:
            last_row = conn.execute("SELECT value FROM app_state WHERE key='last_news_success'").fetchone()
        last_success = float(last_row[0]) if last_row else None
        feeds = []
        for row in self.get_feed_statuses():
            if row["consecutive_failures"]:
                state = "error"
            elif row["last_success"] is not None:
                state = "ok"
            else:
                state = "waiting"
            feeds.append({
                "name": row["name"], "state": state, "last_attempt": row["last_attempt"],
                "last_success": row["last_success"],
                "consecutive_failures": row["consecutive_failures"],
                "next_attempt": row["next_attempt"], "error": row["error"],
                "poll_seconds": row.get("poll_seconds") or poll_interval,
            })
        failures = sum(feed["state"] == "error" for feed in feeds)
        if last_success is None and failures:
            state = "error"
        elif last_success is None:
            state = "starting"
        elif now - last_success > stale_after:
            state = "stale"
        elif failures:
            state = "degraded"
        else:
            state = "healthy"
        available_feeds = sum(feed["state"] != "error" or (feed["next_attempt"] or 0) <= now for feed in feeds)
        return {
            "state": state,
            "last_success": last_success,
            "age_seconds": max(0.0, now - last_success) if last_success is not None else None,
            "stale_after_seconds": stale_after,
            "feeds": feeds,
            "source_count": len(feeds),
            "poll_interval": poll_interval,
            "fastest_poll_seconds": min((float(feed["poll_seconds"] or poll_interval) for feed in feeds), default=poll_interval),
            "available_feeds": available_feeds,
            "events": event_status,
        }

    def count(self) -> int:
        with _connection(self.db_path) as conn:
            row = conn.execute("SELECT COUNT(*) FROM news_items").fetchone()
            return int(row[0]) if row else 0

    def prune(self, keep: int = 1000) -> int:
        with _connection(self.db_path) as conn:
            conn.execute(
                """
                DELETE FROM news_items
                WHERE id NOT IN (
                    SELECT id FROM news_items
                    ORDER BY published DESC, created_at DESC
                    LIMIT ?
                )
                """,
                (keep,),
            )
            conn.commit()
            return conn.total_changes

    def search_news(self, query: str = "", *, offset: int = 0, limit: int = 12) -> dict[str, Any]:
        query = query.strip()
        offset = max(0, int(offset))
        limit = min(max(1, int(limit)), 100)
        clauses = ""
        params: list[Any] = []
        if query:
            clauses = "WHERE instr(lower(title), lower(?)) > 0 OR instr(lower(description), lower(?)) > 0 OR instr(lower(provider_name), lower(?)) > 0"
            params.extend((query, query, query))

        with _connection(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            total = conn.execute(f"SELECT COUNT(*) FROM news_items {clauses}", params).fetchone()[0]
            rows = conn.execute(
                f"SELECT * FROM news_items {clauses} ORDER BY published DESC, created_at DESC LIMIT ? OFFSET ?",
                [*params, limit, offset],
            ).fetchall()

        result = []
        for row in rows:
            result.append({
                "id": row["id"], "title": row["title"], "description": row["description"] or "",
                "published": row["published"], "created_at": row["created_at"],
                "urgency": row["urgency"], "permission": row["permission"],
                "story_path": row["story_path"], "link": row["link"],
                "provider_id": row["provider_id"], "provider_name": row["provider_name"],
                "provider_logo_id": row["provider_logo_id"],
                "related_symbols": json.loads(row["related_symbols"]) if row["related_symbols"] else [],
                "sentiment": row["sentiment"], "sentiment_reasoning": row["sentiment_reasoning"] or "",
                "sentiment_intensity": row["sentiment_intensity"] or "medium",
            })
        return {"items": result, "total": int(total), "offset": offset, "limit": limit}

    def fetch_recent(self, limit: int = 50) -> list[dict[str, Any]]:
        return self.search_news(limit=limit)["items"]

    def stats(self) -> dict[str, Any]:
        with _connection(self.db_path) as conn:
            now = int(time.time())
            total = conn.execute("SELECT COUNT(*) FROM news_items").fetchone()[0]
            last_hour = conn.execute(
                "SELECT COUNT(*) FROM news_items WHERE published >= ?", (now - 3600,)
            ).fetchone()[0]
            last_24h = conn.execute(
                "SELECT COUNT(*) FROM news_items WHERE published >= ?", (now - 86400,)
            ).fetchone()[0]
            latest_created = conn.execute("SELECT MAX(created_at) FROM news_items").fetchone()[0]
            provider_rows = conn.execute(
                "SELECT provider_name, COUNT(*) AS c FROM news_items GROUP BY provider_name ORDER BY c DESC"
            ).fetchall()

        return {
            "total": int(total),
            "last_hour": int(last_hour),
            "last_24h": int(last_24h),
            "latest_created_at": latest_created,
            "providers": [{"name": row[0], "count": int(row[1])} for row in provider_rows],
        }

    def upsert_event_analysis(
        self, event_key: str, event_name: str, currency: str, country: str,
        event_time: float, impact: str, forecast: str, previous: str,
        sentiment: str, reasoning: str,
    ) -> None:
        with _connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO event_analysis (
                    event_key, event_name, currency, country, event_time,
                    impact, forecast, previous, sentiment, reasoning
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_key) DO UPDATE SET
                    sentiment=excluded.sentiment,
                    reasoning=excluded.reasoning,
                    analyzed_at=CURRENT_TIMESTAMP
                """,
                (event_key, event_name, currency, country, event_time,
                 impact, forecast, previous, sentiment, reasoning),
            )
            conn.commit()

    def fetch_unanalyzed_events(self, cutoff_time: float) -> list[dict[str, Any]]:
        with _connection(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT event_key, event_name, currency, country, event_time,
                       impact, forecast, previous
                FROM event_analysis
                WHERE sentiment IS NULL AND event_time > ?
                ORDER BY event_time ASC
                """,
                (cutoff_time,),
            ).fetchall()
        return [dict(row) for row in rows]

    def seed_event(self, event_key: str, event_name: str, currency: str,
                   country: str, event_time: float, impact: str,
                   forecast: str, previous: str) -> None:
        with _connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO event_analysis (
                    event_key, event_name, currency, country, event_time,
                    impact, forecast, previous
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (event_key, event_name, currency, country, event_time,
                 impact, forecast, previous),
            )
            conn.commit()

    def fetch_event_analyses(self) -> dict[str, dict[str, str]]:
        with _connection(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT event_key, event_name, currency, country, event_time,
                       impact, forecast, previous, sentiment, reasoning,
                       analyzed_at
                FROM event_analysis
                """
            ).fetchall()
        return {
            row["event_key"]: {
                "event": row["event_name"], "currency": row["currency"],
                "country": row["country"], "time": row["event_time"],
                "impact": row["impact"], "forecast": row["forecast"],
                "previous": row["previous"], "sentiment": row["sentiment"],
                "reasoning": row["reasoning"] or "", "analyzed_at": row["analyzed_at"],
            }
            for row in rows
        }
