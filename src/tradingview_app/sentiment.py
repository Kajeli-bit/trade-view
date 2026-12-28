from __future__ import annotations

import json
import re
import sys
from typing import Any

import httpx

BATCH_SIZE = 5

SYSTEM_PROMPT = """You are a gold-market analyst. Given a list of news headlines and descriptions, classify each one's expected short-term impact on the gold price (XAU/USD).

For each item, return:
- "sentiment": "buy", "sell", or "neutral"
- "intensity": "high", "medium", or "low" — how strongly this news is expected to move gold prices
  - "high" = major market-moving event (Fed rate decision, CPI surprise, war escalation, central bank gold buying)
  - "medium" = notable but not dominant factor (moderate data shift, sector news, secondary economy data)
  - "low" = minor or indirect impact (peripheral data, minor currency moves, isolated sector story)
- "reasoning": one sentence explaining the sentiment and intensity

Consider: Fed policy, inflation, USD strength, geopolitical risk, central bank buying, mining supply, recession fears, and other gold-price drivers.

Return ONLY a JSON object with this exact structure, no other text:
{"results": [{"id": "<item_id>", "sentiment": "buy|sell|neutral", "intensity": "high|medium|low", "reasoning": "<one sentence>"}]}"""

EVENT_SYSTEM_PROMPT = """You are a gold-market analyst. Given an upcoming economic event, predict its expected short-term impact on the gold price (XAU/USD).

Consider: what the event measures, how its forecast compares to the previous value, the currency involved, and how gold typically reacts to this type of economic data.

- "buy" — the event outcome is likely bullish for gold (pushes price UP)
- "sell" — the event outcome is likely bearish for gold (pushes price DOWN)
- "neutral" — no clear directional impact on gold

Return ONLY a JSON object with this exact structure, no other text:
{"sentiment": "buy|sell|neutral", "reasoning": "<one sentence>"}"""


def _is_gemini(base_url: str) -> bool:
    return "google" in base_url.lower() or "generativelanguage" in base_url.lower()


# ---------------------------------------------------------------------------
# OpenAI-compatible caller (MiMo, OpenAI, Ollama, etc.)
# ---------------------------------------------------------------------------

def _call_openai_compatible(
    api_key: str,
    base_url: str,
    model: str,
    system_prompt: str,
    user_content: str,
) -> str | None:
    url = f"{base_url.rstrip('/')}/chat/completions"

    try:
        response = httpx.post(
            url,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
            },
            json={
                "model": model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_content},
                ],
                "temperature": 0.1,
            },
            timeout=60.0,
        )
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status == 429:
            print(f"Warning: rate limit hit for {model} (429), trying next model...", file=sys.stderr)
        else:
            print(f"Warning: API error {status} for {model}: {exc}", file=sys.stderr)
        return None
    except (httpx.HTTPError, httpx.TimeoutException) as exc:
        print(f"Warning: request failed for {model}: {exc}", file=sys.stderr)
        return None

    try:
        body = response.json()
        return body["choices"][0]["message"]["content"]
    except (KeyError, IndexError, json.JSONDecodeError) as exc:
        print(f"Warning: failed to parse response from {model}: {exc}", file=sys.stderr)
        return None


# ---------------------------------------------------------------------------
# Gemini caller
# ---------------------------------------------------------------------------

def _call_gemini(
    api_key: str,
    base_url: str,
    model: str,
    system_prompt: str,
    user_content: str,
) -> str | None:
    url = f"{base_url.rstrip('/')}/models/{model}:generateContent?key={api_key}"

    try:
        response = httpx.post(
            url,
            headers={"Content-Type": "application/json"},
            json={
                "systemInstruction": {"parts": [{"text": system_prompt}]},
                "contents": [{"role": "user", "parts": [{"text": user_content}]}],
                "generationConfig": {"temperature": 0.1},
            },
            timeout=60.0,
        )
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status == 429:
            print(f"Warning: Gemini quota hit for {model} (429), trying next model...", file=sys.stderr)
        else:
            print(f"Warning: Gemini error {status} for {model}: {exc}", file=sys.stderr)
        return None
    except (httpx.HTTPError, httpx.TimeoutException) as exc:
        print(f"Warning: Gemini request failed for {model}: {exc}", file=sys.stderr)
        return None

    try:
        body = response.json()
        return body["candidates"][0]["content"]["parts"][0]["text"]
    except (KeyError, IndexError, json.JSONDecodeError) as exc:
        print(f"Warning: failed to parse Gemini response from {model}: {exc}", file=sys.stderr)
        return None


# ---------------------------------------------------------------------------
# Unified caller — routes to Gemini or OpenAI-compatible based on base_url
# ---------------------------------------------------------------------------

def _call_llm(
    api_key: str,
    base_url: str,
    model: str,
    system_prompt: str,
    user_content: str,
) -> str | None:
    if _is_gemini(base_url):
        return _call_gemini(api_key, base_url, model, system_prompt, user_content)
    return _call_openai_compatible(api_key, base_url, model, system_prompt, user_content)


# ---------------------------------------------------------------------------
# News sentiment analysis
# ---------------------------------------------------------------------------

def _build_user_content(items: list[dict[str, Any]]) -> str:
    lines: list[str] = []
    for i, item in enumerate(items, 1):
        desc = item.get("description") or ""
        lines.append(f'{i}. [{item["id"]}] {item["title"]}')
        if desc:
            lines.append(f"   {desc[:200]}")

    return "Classify each headline's impact on gold price:\n\n" + "\n".join(lines)


def _parse_response(text: str, items: list[dict[str, Any]]) -> dict[str, dict[str, str]]:
    match = re.search(r"\{[\s\S]*\"results\"[\s\S]*\}", text)
    if not match:
        return {}

    try:
        data = json.loads(match.group())
    except json.JSONDecodeError:
        return {}

    valid_ids = [item["id"] for item in items]
    valid_id_set = set(valid_ids)
    # Build a lookup that strips brackets from IDs (some models wrap them)
    id_lookup = {vid.strip("[]"): vid for vid in valid_id_set}
    results: dict[str, dict[str, str]] = {}
    for i, entry in enumerate(data.get("results", [])):
        raw_id = entry.get("id", "")
        clean_id = raw_id.strip("[]")
        # Match by exact ID, stripped ID, or position fallback
        if clean_id in id_lookup:
            item_id = id_lookup[clean_id]
        elif raw_id in valid_id_set:
            item_id = raw_id
        elif i < len(valid_ids):
            item_id = valid_ids[i]
        else:
            continue
        sentiment = entry.get("sentiment", "").lower()
        intensity = entry.get("intensity", "medium").lower()
        if intensity not in ("high", "medium", "low"):
            intensity = "medium"
        if sentiment in ("buy", "sell", "neutral"):
            results[item_id] = {
                "sentiment": sentiment,
                "intensity": intensity,
                "reasoning": entry.get("reasoning", ""),
            }
    return results


def analyze_sentiment(
    items: list[dict[str, Any]],
    api_key: str,
    base_url: str,
    model: str,
) -> dict[str, dict[str, str]]:
    if not items:
        return {}

    user_content = _build_user_content(items)
    models = [m.strip() for m in model.split(",") if m.strip()]

    for m in models:
        content = _call_llm(api_key, base_url, m, SYSTEM_PROMPT, user_content)
        if content:
            results = _parse_response(content, items)
            if results:
                return results
            print(f"Warning: {m} returned unparseable response, trying next model...", file=sys.stderr)

    print("Warning: all models failed or returned unparseable responses.", file=sys.stderr)
    return {}


# ---------------------------------------------------------------------------
# Event impact analysis
# ---------------------------------------------------------------------------

def _build_event_content(event: dict[str, Any]) -> str:
    from datetime import datetime, timezone
    ts = event.get("time") or event.get("event_time", 0)
    name = event.get("event") or event.get("event_name", "Unknown")
    release = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%b %d, %Y %H:%M UTC")
    lines = [
        f"Event: {name}",
        f"Currency: {event.get('currency', '')}",
        f"Country: {event.get('country', '')}",
        f"Forecast: {event.get('forecast') or 'N/A'}",
        f"Previous: {event.get('previous') or 'N/A'}",
        f"Impact: {event.get('impact') or 'unknown'}",
        f"Release: {release}",
    ]
    return "Predict this event's impact on gold price:\n\n" + "\n".join(lines)


def _parse_event_response(text: str) -> dict[str, str] | None:
    match = re.search(r"\{[^{}]*\"sentiment\"[^{}]*\}", text)
    if not match:
        return None
    try:
        data = json.loads(match.group())
    except json.JSONDecodeError:
        return None
    sentiment = data.get("sentiment", "").lower()
    if sentiment not in ("buy", "sell", "neutral"):
        return None
    return {"sentiment": sentiment, "reasoning": data.get("reasoning", "")}


def analyze_event_impact(
    event: dict[str, Any],
    api_key: str,
    base_url: str,
    model: str,
) -> dict[str, str] | None:
    user_content = _build_event_content(event)
    models = [m.strip() for m in model.split(",") if m.strip()]

    for m in models:
        content = _call_llm(api_key, base_url, m, EVENT_SYSTEM_PROMPT, user_content)
        if content:
            result = _parse_event_response(content)
            if result:
                return result
            print(f"Warning: {m} returned unparseable event response, trying next model...", file=sys.stderr)

    print("Warning: all models failed for event analysis.", file=sys.stderr)
    return None
