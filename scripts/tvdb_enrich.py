#!/usr/bin/env python3
"""
Built-in Post-Processor: TVDB v4 Metadata & Poster Enricher (io_format = json)
Uses TVDB v4 API (https://api4.thetvdb.com/v4) with persistent disk caching for both
the JWT token and per-title metadata lookups.

Env vars:
  TVDB_API_KEY=<TVDB v4 API key>
  TVDB_PIN=<TVDB subscriber PIN, optional>
  TVDB_LANG=eng (default)
  MAX_LOOKUPS=100 (max new uncached TVDB searches per run)
"""
import json
import os
import re
import sys
import time
import httpx

CACHE_DIR = os.environ.get("EPGHUB_CACHE_DIR", "/tmp/tvh_epg_hub_cache")
API_KEY = os.environ.get("TVDB_API_KEY", "").strip()
PIN = os.environ.get("TVDB_PIN", "").strip()
LANG = os.environ.get("TVDB_LANG", "eng").strip()
MAX_LOOKUPS = int(os.environ.get("MAX_LOOKUPS", "100"))
TVDB_URL = "https://api4.thetvdb.com/v4"

SHOW_ALIASES = {
    "totp": "Top of the Pops",
    "totp2": "TOTP2",
    "corrie": "Coronation Street",
    "motd": "Match of the Day",
    "motd2": "Match of the Day 2",
    "hiz": "History",
    "hgtv": "HGTV",
}


def resolve_alias(title: str) -> str:
    clean = (title or "").strip().lower()
    if clean in SHOW_ALIASES:
        return SHOW_ALIASES[clean]
    for alias, full_name in SHOW_ALIASES.items():
        if re.search(r"\b" + re.escape(alias) + r"\b", clean):
            return re.sub(r"\b" + re.escape(alias) + r"\b", full_name, title, flags=re.IGNORECASE)
    return title.strip()


def get_token(client: httpx.Client, token_path: str) -> str | None:
    if os.path.isfile(token_path):
        try:
            tok = json.load(open(token_path, "r", encoding="utf-8"))
            if tok.get("token") and time.time() - tok.get("ts", 0) < 86400 * 14:
                return tok["token"]
        except Exception:
            pass
    payload = {"apikey": API_KEY}
    if PIN:
        payload["pin"] = PIN
    r = client.post(f"{TVDB_URL}/login", json=payload, timeout=10)
    r.raise_for_status()
    token = r.json().get("data", {}).get("token")
    if token:
        try:
            json.dump({"token": token, "ts": time.time()}, open(token_path, "w", encoding="utf-8"))
        except Exception:
            pass
    return token


def main():
    data = json.load(sys.stdin)
    if not API_KEY:
        sys.stderr.write("tvdb_enrich: set TVDB_API_KEY in step env; passing through unchanged.\n")
        json.dump(data, sys.stdout, ensure_ascii=False)
        return

    os.makedirs(CACHE_DIR, exist_ok=True)
    token_path = os.path.join(CACHE_DIR, "tvdb_token.json")
    cache_path = os.path.join(CACHE_DIR, "tvdb_cache.json")
    cache = {}
    if os.path.isfile(cache_path):
        try:
            cache = json.load(open(cache_path, "r", encoding="utf-8"))
        except Exception:
            cache = {}

    lookups = 0
    enriched = 0
    cache_hits = 0

    with httpx.Client(timeout=10) as client:
        try:
            token = get_token(client, token_path)
        except Exception as e:
            sys.stderr.write(f"tvdb_enrich: login failed: {e}\n")
            json.dump(data, sys.stdout, ensure_ascii=False)
            return

        if not token:
            sys.stderr.write("tvdb_enrich: no token returned\n")
            json.dump(data, sys.stdout, ensure_ascii=False)
            return

        headers = {"Authorization": f"Bearer {token}"}

        for ch in data.get("channels", []):
            for p in ch.get("programmes", []):
                titles = p.get("title") or {}
                raw_title = next(iter(titles.values()), "") if isinstance(titles, dict) else str(titles)
                if not raw_title or len(raw_title.strip()) < 2:
                    continue
                query = resolve_alias(raw_title)
                key = query.lower()

                if key in cache:
                    cache_hits += 1
                else:
                    if lookups >= MAX_LOOKUPS:
                        continue
                    try:
                        r = client.get(
                            f"{TVDB_URL}/search",
                            params={"query": query, "limit": 5},
                            headers=headers,
                        )
                        r.raise_for_status()
                        items = [
                            x for x in (r.json().get("data") or [])
                            if x.get("type") in ("series", "movie")
                        ]
                        if items:
                            # Prefer exact case-insensitive title match, else first result
                            exact = next((x for x in items if (x.get("name") or "").strip().lower() == key), items[0])
                            img = exact.get("image_url") or exact.get("thumbnail")
                            ov = exact.get("overview") or ""
                            if isinstance(exact.get("overviews"), dict) and exact["overviews"].get(LANG):
                                ov = exact["overviews"][LANG]
                            year = str(exact.get("year") or "")[:4]
                            cache[key] = {
                                "poster": img if (img and img.startswith("http")) else None,
                                "overview": ov,
                                "year": year,
                                "tvdb_id": exact.get("tvdb_id"),
                            }
                        else:
                            cache[key] = None
                        lookups += 1
                    except Exception as e:
                        sys.stderr.write(f"tvdb_enrich lookup error for '{query}': {e}\n")
                        continue

                meta = cache.get(key)
                if not meta:
                    continue
                changed = False
                if meta.get("poster"):
                    imgs = p.setdefault("images", [])
                    if not any(i.get("url") == meta["poster"] for i in imgs):
                        imgs.append({"url": meta["poster"], "type": "poster"})
                        changed = True
                if meta.get("year") and not p.get("date"):
                    p["date"] = meta["year"]
                    changed = True
                if meta.get("overview") and not p.get("desc"):
                    p["desc"] = {LANG: meta["overview"]}
                    changed = True
                if changed:
                    enriched += 1

    try:
        json.dump(cache, open(cache_path, "w", encoding="utf-8"), ensure_ascii=False)
    except Exception:
        pass
    sys.stderr.write(f"tvdb_enrich: enriched {enriched} programmes ({lookups} new lookups, {cache_hits} cache hits)\n")
    json.dump(data, sys.stdout, ensure_ascii=False)


if __name__ == "__main__":
    main()
