#!/usr/bin/env python3
"""
Built-in Post-Processor: Episode Number Scraper (io_format = json)
Extracts S04E13, Series 4 Episode 13, Season 2 Ep 5, or 4x13 from title/subtitle/desc
and populates episode.xmltv_ns + episode.onscreen.
"""
import json
import re
import sys

PATTERNS = [
    re.compile(r"\bS(\d{1,2})\s*E(\d{1,3})\b", re.IGNORECASE),
    re.compile(r"\b(?:Season|Series)\s+(\d{1,2})[\s,:-]+(?:Episode|Ep\.?)\s+(\d{1,3})\b", re.IGNORECASE),
    re.compile(r"\b(\d{1,2})x(\d{1,3})\b"),
]


def extract_ep(text: str):
    for pat in PATTERNS:
        m = pat.search(text)
        if m:
            s, e = int(m.group(1)), int(m.group(2))
            if 1 <= s <= 99 and 1 <= e <= 999:
                return s, e
    return None


def main():
    data = json.load(sys.stdin)
    enriched = 0
    for ch in data.get("channels", []):
        for p in ch.get("programmes", []):
            ep = p.get("episode") or {}
            if ep.get("xmltv_ns"):
                continue
            blobs = []
            for field in ("title", "subtitle", "desc"):
                v = p.get(field)
                if isinstance(v, dict):
                    blobs.extend(v.values())
                elif isinstance(v, str):
                    blobs.append(v)
            found = extract_ep(" ".join(str(b) for b in blobs if b))
            if found:
                s, e = found
                p["episode"] = {
                    "xmltv_ns": f"{s - 1}.{e - 1}.",
                    "onscreen": f"S{s:02d}E{e:02d}",
                }
                enriched += 1
    sys.stderr.write(f"sxxexx: extracted episode numbers for {enriched} programmes\n")
    json.dump(data, sys.stdout, ensure_ascii=False)


if __name__ == "__main__":
    main()
