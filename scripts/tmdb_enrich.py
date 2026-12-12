#!/usr/bin/env python3
"""
Built-in Post-Processor: TMDB Movie & Series Enricher (io_format = json)
Fetches poster artwork, release year, and missing descriptions from TMDB.
Env vars:
  TMDB_API_KEY=<your TMDB v3 API key>
  TMDB_LANG=en-US (default)
  MAX_LOOKUPS=100 (cap uncached API lookups per run)
"""
import json
import os
import sys
import httpx

CACHE_DIR = os.environ.get("EPGHUB_CACHE_DIR", "/tmp/tvh_epg_hub_cache")
API_KEY = os.environ.get("TMDB_API_KEY", "").strip()
LANG = os.environ.get("TMDB_LANG", "en-US")
MAX_LOOKUPS = int(os.environ.get("MAX_LOOKUPS", "100"))
IMG_BASE = "https://image.tmdb.org/t/p/w500"


def main():
    data = json.load(sys.stdin)
    if not API_KEY:
        sys.stderr.write("tmdb_enrich: set TMDB_API_KEY in step env; passing through unchanged.\n")
        json.dump(data, sys.stdout, ensure_ascii=False)
        return

    os.makedirs(CACHE_DIR, exist_ok=True)
    cache_path = os.path.join(CACHE_DIR, "tmdb_cache.json")
    cache = {}
    if os.path.isfile(cache_path):
        try:
            cache = json.load(open(cache_path, "r", encoding="utf-8"))
        except Exception:
            cache = {}

    lookups = 0
    enriched = 0

    with httpx.Client(timeout=10) as client:
        for ch in data.get("channels", []):
            for p in ch.get("programmes", []):
                titles = p.get("title") or {}
                title = next(iter(titles.values()), "") if isinstance(titles, dict) else str(titles)
                if not title or len(title) < 2:
                    continue
                key = title.strip().lower()
                if key not in cache:
                    if lookups >= MAX_LOOKUPS:
                        continue
                    try:
                        r = client.get(
                            "https://api.themoviedb.org/3/search/multi",
                            params={"api_key": API_KEY, "query": title, "language": LANG},
                        )
                        r.raise_for_status()
                        results = [x for x in r.json().get("results", []) if x.get("media_type") in ("movie", "tv")]
                        if results:
                            top = results[0]
                            cache[key] = {
                                "poster": (IMG_BASE + top["poster_path"]) if top.get("poster_path") else None,
                                "overview": top.get("overview") or "",
                                "year": (top.get("release_date") or top.get("first_air_date") or "")[:4],
                            }
                        else:
                            cache[key] = None
                        lookups += 1
                    except Exception as e:
                        sys.stderr.write(f"tmdb error for '{title}': {e}\n")
                        continue

                meta = cache.get(key)
                if not meta:
                    continue
                if meta.get("poster"):
                    imgs = p.setdefault("images", [])
                    if not any(i.get("url") == meta["poster"] for i in imgs):
                        imgs.append({"url": meta["poster"], "type": "poster"})
                if meta.get("year") and not p.get("date"):
                    p["date"] = meta["year"]
                if meta.get("overview") and not p.get("desc"):
                    p["desc"] = {"en": meta["overview"]}
                enriched += 1

    try:
        json.dump(cache, open(cache_path, "w", encoding="utf-8"), ensure_ascii=False)
    except Exception:
        pass
    sys.stderr.write(f"tmdb_enrich: enriched {enriched} programmes ({lookups} new TMDB lookups)\n")
    json.dump(data, sys.stdout, ensure_ascii=False)


if __name__ == "__main__":
    main()
