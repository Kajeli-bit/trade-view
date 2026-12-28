# Gold Market News

A local Python dashboard that collects gold-market headlines from Google News RSS, stores them in SQLite, and can optionally analyze headlines with an LLM.

## What it does

- Checks four focused Google News searches for XAUUSD, bullion, COMEX, gold miners/ETFs, gold-linked central-bank news, and gold-related macro/geopolitical catalysts every five seconds by default.
- Supplements search coverage with primary-source Federal Reserve, U.S. BLS, BEA, and ECB feeds, plus CNBC Finance. The Fed and BLS feeds cover policy and inflation/jobs releases; BEA covers PCE/GDP; ECB adds central-bank context. Per-source refresh intervals respect publisher RSS `ttl`, HTTP cache headers, `Retry-After`, and exponential failure backoff. CNBC's declared 60-minute TTL and BEA's 17-minute TTL are honored.
- Fetches due feeds concurrently. The scheduler waits for the next due feed rather than refetching every source at the fastest search rate.
- Sends conditional requests when a source provides ETag or Last-Modified; cached feed bodies are retained so a 304 response does not hide items. RSS 2.0 and Atom feeds are supported.
- Filters broad sources to gold/metals or gold-relevant macro terms, canonicalizes article links to deduplicate the same story syndicated across sources, and stores original publication timestamps (missing dates are not mislabeled as new).
- Deduplicates stories by provider ID and GUID, accepts late-arriving older stories, and keeps the newest 1,000 articles.
- Serves a browser dashboard with server-side search over the complete saved history and 12 headlines per page.
- Exposes `/api/news`, `/api/stats`, `/api/events`, and `/api/status` on the local dashboard server.
- Optionally fetches Finnhub headlines when `FINNHUB_API_KEY` is set. Optional Gemini or OpenAI-compatible headline and event analysis is enabled with `--analyze` and configured API credentials.

The economic-events panel uses the MetalsMine calendar. The `/api/status` endpoint and dashboard surface calendar errors and retry timing rather than presenting a failed feed as an empty healthy calendar. The five-second Google News checks are a best-effort alert lane—not an instant-publication guarantee: publisher release timing and Google indexing are outside the poller's control. Official agency feeds update only when a release is published; the poller respects their RSS `ttl` and HTTP cache headers. No publicly usable, gold-specific publisher feed was independently verified, so the defaults favor Google News discovery and verifiable financial/official sources. Always confirm headlines against the original publisher before trading; feeds are not live XAUUSD prices or trading signals. Source terms may limit automated collection or reuse.

Verified feed references: [Federal Reserve feeds](https://www.federalreserve.gov/feeds/feeds.htm), [BLS feeds](https://www.bls.gov/feed/), [BEA news releases](https://apps.bea.gov/rss/rss.xml), [ECB RSS](https://www.ecb.europa.eu/home/html/rss.en.html), and [CNBC RSS](https://www.cnbc.com/rss-feeds/).

## Requirements and setup

Python 3.10 or newer is required. The runtime dependency `httpx` is declared directly in `pyproject.toml`.

### Windows PowerShell

```powershell
cd C:\Users\USER\Projects\tradingview
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e .
```

If PowerShell does not allow activating the environment, call its interpreter directly:

```powershell
.\.venv\Scripts\python.exe -m pip install -e .
```

### macOS / Linux

```bash
cd /path/to/tradingview
python3 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e .
```

## Run

Start polling and the dashboard at <http://127.0.0.1:8000>:

```bash
python -m tradingview_app.cli --poll --dashboard --dashboard-host 127.0.0.1 --dashboard-port 8000 --db-path tradingview.db
```

The default fast-search poll-start interval is five seconds. Use `--poll-interval 10` to reduce requests; it acts as a minimum for all sources. The primary-source schedule is 60 seconds for Fed releases, 5 minutes for BLS/ECB, at least 17 minutes for BEA, and 60 minutes for CNBC Finance; publisher TTL/cache headers may make a feed update less frequently. The dashboard binds to loopback by default.

Other useful commands:

```bash
# One fetch, then exit
python -m tradingview_app.cli --db-path tradingview.db

# Fetch a selected list of RSS URLs
python -m tradingview_app.cli --providers https://example.com/feed.xml

# Enable optional LLM sentiment analysis; configure credentials in .env first
python -m tradingview_app.cli --poll --dashboard --analyze --db-path tradingview.db
```

`--providers` accepts custom RSS or Atom feed URLs. Custom feeds are checked at `--poll-interval`; built-in sources use their own schedules and market-catalyst filters. `--poll-interval` sets the minimum cycle interval. Polling only reduces this application's detection delay; publisher/aggregator release time, indexing, and feed cache/TTL still determine when a new item can be seen.

Verified feed references: [Federal Reserve press releases](https://www.federalreserve.gov/feeds/feeds.htm), [BLS CPI and latest indicators](https://www.bls.gov/feed/), [BEA news releases](https://apps.bea.gov/rss/rss.xml), [ECB RSS feeds](https://www.ecb.europa.eu/home/html/rss.en.html), and [CNBC RSS feeds](https://www.cnbc.com/rss-feeds/). These are headline-monitoring feeds; they do not provide a real-time XAUUSD quote.

## API

- `GET /api/news?q=<text>&limit=12&offset=0` searches title, description, and provider name across all retained stories. It returns `{items, total, offset, limit}`. Limits are capped at 100 and the search term at 200 characters.
- `GET /api/status` reports overall freshness, last successful news poll, per-feed failures/backoff and next-check intervals, and economic-calendar status.
- `GET /api/stats` reports saved story counts and provider totals.
- `GET /api/events?limit=40` returns the cached economic calendar with any saved impact analysis.

## Tests

The unit suite uses temporary SQLite databases and mocks external requests; it does not require live RSS/calendar/Finnhub/LLM services:

```bash
python -m unittest discover -s tests -v
```
