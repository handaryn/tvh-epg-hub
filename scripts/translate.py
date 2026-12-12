#!/usr/bin/env python3
"""
Built-in Post-Processor: Multilingual EPG Translator (io_format = json)
Adds a translated language entry to title/subtitle/desc while preserving original text.
Supports LibreTranslate (LIBRETRANSLATE_URL) or local Ollama (OLLAMA_URL + OLLAMA_MODEL).
Env vars:
  TARGET_LANG=eng (ISO 639-2/1 target lang key, default: eng)
  LIBRETRANSLATE_URL=http://127.0.0.1:5000/translate (optional)
  LIBRETRANSLATE_API_KEY=... (optional)
  OLLAMA_URL=http://127.0.0.1:11434/api/generate (optional)
  OLLAMA_MODEL=llama3.2 (optional)
  MAX_TRANSLATIONS=500 (cap per run)
"""
import hashlib
import json
import os
import sys
import httpx

CACHE_DIR = os.environ.get("EPGHUB_CACHE_DIR", "/tmp/tvh_epg_hub_cache")
TARGET_LANG = os.environ.get("TARGET_LANG", "eng")
LT_URL = os.environ.get("LIBRETRANSLATE_URL", "").strip()
LT_KEY = os.environ.get("LIBRETRANSLATE_API_KEY", "").strip()
OLLAMA_URL = os.environ.get("OLLAMA_URL", "").strip()
OLLAMA_MODEL = os.environ.get("OLLAMA_MODEL", "llama3.2").strip()
MAX_TRANS = int(os.environ.get("MAX_TRANSLATIONS", "500"))


def load_cache(path: str) -> dict:
    if os.path.isfile(path):
        try:
            return json.load(open(path, "r", encoding="utf-8"))
        except Exception:
            return {}
    return {}


def translate_text(client: httpx.Client, text: str) -> str | None:
    if LT_URL:
        payload = {"q": text, "source": "auto", "target": TARGET_LANG[:2], "format": "text"}
        if LT_KEY:
            payload["api_key"] = LT_KEY
        r = client.post(LT_URL, json=payload, timeout=15)
        r.raise_for_status()
        return r.json().get("translatedText")
    if OLLAMA_URL:
        prompt = f"Translate the following TV guide text to {TARGET_LANG}. Reply with ONLY the translation:\n\n{text}"
        r = client.post(OLLAMA_URL, json={"model": OLLAMA_MODEL, "prompt": prompt, "stream": False}, timeout=30)
        r.raise_for_status()
        return r.json().get("response", "").strip()
    return None


def main():
    data = json.load(sys.stdin)
    if not LT_URL and not OLLAMA_URL:
        sys.stderr.write("translate: set LIBRETRANSLATE_URL or OLLAMA_URL in step env; passing through unchanged.\n")
        json.dump(data, sys.stdout, ensure_ascii=False)
        return

    os.makedirs(CACHE_DIR, exist_ok=True)
    cache_path = os.path.join(CACHE_DIR, f"translate_{TARGET_LANG}.json")
    cache = load_cache(cache_path)
    done = 0
    hits = 0

    with httpx.Client() as client:
        for ch in data.get("channels", []):
            for p in ch.get("programmes", []):
                for field in ("title", "subtitle", "desc"):
                    d = p.get(field)
                    if not isinstance(d, dict) or not d:
                        continue
                    if TARGET_LANG in d or TARGET_LANG[:2] in d:
                        continue
                    src_text = next(iter(d.values()))
                    if not src_text:
                        continue
                    h = hashlib.sha1(src_text.encode("utf-8")).hexdigest()
                    if h in cache:
                        d[TARGET_LANG] = cache[h]
                        hits += 1
                        continue
                    if done >= MAX_TRANS:
                        continue
                    try:
                        tr = translate_text(client, src_text)
                        if tr:
                            d[TARGET_LANG] = tr
                            cache[h] = tr
                            done += 1
                    except Exception as e:
                        sys.stderr.write(f"translate error: {e}\n")

    try:
        json.dump(cache, open(cache_path, "w", encoding="utf-8"), ensure_ascii=False)
    except Exception:
        pass
    sys.stderr.write(f"translate: {done} new translations, {hits} cache hits (target={TARGET_LANG})\n")
    json.dump(data, sys.stdout, ensure_ascii=False)


if __name__ == "__main__":
    main()
