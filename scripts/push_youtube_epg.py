#!/usr/bin/env python3
"""
Auto-discover ALL YouTube channels from Tvheadend's API (mux -> service -> channel UUID),
scrape YouTube's /streams tab for active LIVE broadcasts & UPCOMING scheduled streams,
and push structured JSON EPG directly to TVH EPG Hub (POST /api/v1/epg).

Env vars:
  EPGHUB_URL=http://127.0.0.1:8765
  EPGHUB_TOKEN=epghub_...
  TVH_URL / TVH_USER / TVH_PASS (optional; auto-read from EPG Hub /api/settings if unset)
  DRY_RUN=0 (set to 1 to validate without pushing to xmltv.sock)
"""
from __future__ import annotations

import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx
import requests
from requests.auth import HTTPBasicAuth, HTTPDigestAuth

EPGHUB_URL = os.environ.get("EPGHUB_URL", "http://127.0.0.1:8765").rstrip("/")
EPGHUB_TOKEN = os.environ.get("EPGHUB_TOKEN", "").strip()
DRY_RUN = os.environ.get("DRY_RUN", "0") == "1"

YT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Cookie": "SOCS=CAESEwgDEgk2OTg5OTY0NTQaAmVuIAEaBgiA_LyaBg;",
    "Accept-Language": "en-US,en;q=0.9",
}


def _tvh_get(session: requests.Session, base: str, path: str, user: str, pwd: str, params=None) -> dict:
    r = session.get(f"{base.rstrip('/')}{path}", params=params, timeout=20)
    if r.status_code == 401 and user:
        session.auth = HTTPBasicAuth(user, pwd)
        r = session.get(f"{base.rstrip('/')}{path}", params=params, timeout=20)
    r.raise_for_status()
    return r.json()


def discover_youtube_channels(tvh_url: str, tvh_user: str, tvh_pass: str) -> List[Dict[str, str]]:
    """Map every YouTube mux -> service -> TVH channel UUID & name."""
    sess = requests.Session()
    if tvh_user:
        sess.auth = HTTPDigestAuth(tvh_user, tvh_pass)

    muxes = _tvh_get(sess, tvh_url, "/api/mpegts/mux/grid", tvh_user, tvh_pass, {"limit": 5000}).get("entries", [])
    services = _tvh_get(sess, tvh_url, "/api/mpegts/service/grid", tvh_user, tvh_pass, {"limit": 5000}).get("entries", [])
    channels = _tvh_get(sess, tvh_url, "/api/channel/grid", tvh_user, tvh_pass, {"limit": 5000}).get("entries", [])

    # 1. mux_uuid -> youtube URL
    mux_to_url: Dict[str, str] = {}
    for m in muxes:
        raw_url = m.get("iptv_url") or ""
        if "youtube.com" not in raw_url.lower() and "youtu.be" not in raw_url.lower():
            continue
        match = re.search(r"https?://(?:www\.|m\.)?(?:youtube\.com|youtu\.be)/[^\s\"']+", raw_url)
        if match:
            mux_to_url[m["uuid"]] = match.group(0).strip()

    # 2. service_uuid -> youtube URL
    svc_to_url: Dict[str, str] = {}
    for s in services:
        mu = s.get("multiplex_uuid")
        if mu in mux_to_url:
            svc_to_url[s["uuid"]] = mux_to_url[mu]

    # 3. channel -> youtube URL
    found: List[Dict[str, str]] = []
    seen_uuids = set()
    for ch in channels:
        cuuid = ch.get("uuid")
        if not cuuid or cuuid in seen_uuids:
            continue
        for suuid in ch.get("services") or []:
            if suuid in svc_to_url:
                found.append({"uuid": cuuid, "name": (ch.get("name") or "YouTube").strip(), "url": svc_to_url[suuid]})
                seen_uuids.add(cuuid)
                break
    return found


def _walk_key(obj: Any, key: str):
    if isinstance(obj, dict):
        if key in obj:
            yield obj[key]
        for v in obj.values():
            yield from _walk_key(v, key)
    elif isinstance(obj, list):
        for item in obj:
            yield from _walk_key(item, key)


def _to_streams_url(url: str) -> str:
    u = re.sub(r"/(live|streams|videos|featured)/?$", "", url.rstrip("/"))
    if "/@" in u or "/channel/" in u or "/c/" in u or "/user/" in u:
        return u + "/streams"
    return url


def _extract_text(node: Any) -> str:
    if isinstance(node, str):
        return node
    if isinstance(node, dict):
        if "simpleText" in node:
            return str(node["simpleText"])
        if "runs" in node and isinstance(node["runs"], list):
            return "".join(str(r.get("text", "")) for r in node["runs"])
    return ""


def scrape_youtube_channel(ch: Dict[str, str]) -> Tuple[Dict[str, str], List[Dict[str, Any]], str]:
    """Return (ch, programmes_list, status_summary). Checks /live playerResponse + /streams lockupViewModel & videoRenderer."""
    now = datetime.now(timezone.utc)
    now_floor = now.replace(minute=0, second=0, microsecond=0)
    progs: List[Dict[str, Any]] = []
    live_count = 0
    upcoming_count = 0
    seen_vids = set()

    try:
        with httpx.Client(headers=YT_HEADERS, follow_redirects=True, timeout=12) as client:
            # 1. Check /live directly (catches currently LIVE or next scheduled stream via ytInitialPlayerResponse)
            r_live = client.get(ch["url"])
            m_pr = re.search(r"var ytInitialPlayerResponse\s*=\s*(\{.*?\});</script>", r_live.text, re.DOTALL)
            if m_pr:
                try:
                    pr = json.loads(m_pr.group(1))
                    vd = pr.get("videoDetails") or {}
                    vid = vd.get("videoId")
                    title = (vd.get("title") or "").strip()
                    lbd = (pr.get("microformat") or {}).get("playerMicroformatRenderer", {}).get("liveBroadcastDetails") or {}
                    thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg" if vid else None
                    desc = (vd.get("shortDescription") or f"YouTube broadcast on {ch['name']}")[:500]
                    if (vd.get("isLive") is True or lbd.get("isLiveNow") is True) and title:
                        if vid:
                            seen_vids.add(vid)
                        progs.append({
                            "start": now_floor.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "stop": (now_floor + timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "title": {"eng": f"[LIVE] {title}"},
                            "desc": {"eng": desc},
                            "dvb_content": [144],
                            "images": [{"url": thumb, "type": "poster"}] if thumb else [],
                            "new": True,
                        })
                        live_count += 1
                    elif (vd.get("isUpcoming") is True or lbd.get("startTimestamp")) and title and lbd.get("startTimestamp"):
                        dt = datetime.fromisoformat(lbd["startTimestamp"].replace("Z", "+00:00"))
                        if dt > now - timedelta(hours=1):
                            if vid:
                                seen_vids.add(vid)
                            progs.append({
                                "start": dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "stop": (dt + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "title": {"eng": f"[UPCOMING] {title}"},
                                "desc": {"eng": desc},
                                "dvb_content": [144],
                                "images": [{"url": thumb, "type": "poster"}] if thumb else [],
                                "new": True,
                            })
                            upcoming_count += 1
                except Exception:
                    pass

            # 2. Also inspect /streams for modern lockupViewModel + legacy videoRenderer
            streams_url = _to_streams_url(ch["url"])
            r = client.get(streams_url)
            m = re.search(r"var\s+ytInitialData\s*=\s*(\{.*?\});</script>", r.text, re.DOTALL)
            if m:
                data = json.loads(m.group(1))
                # Modern YouTube lockupViewModel
                for lvm in _walk_key(data, "lockupViewModel"):
                    if not isinstance(lvm, dict):
                        continue
                    vid = lvm.get("contentId")
                    if not vid or vid in seen_vids:
                        continue
                    thm = lvm.get("contentImage", {}).get("thumbnailViewModel", {})
                    badges = []
                    for o in thm.get("overlays", []):
                        for b in o.get("thumbnailBottomOverlayViewModel", {}).get("badges", []):
                            tbvm = b.get("thumbnailBadgeViewModel", {})
                            badges.append((tbvm.get("text", ""), tbvm.get("badgeStyle", "")))
                    title = (lvm.get("metadata", {}).get("lockupMetadataViewModel", {}).get("title", {}).get("content") or "").strip()
                    if not title:
                        continue
                    thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
                    if any(txt == "LIVE" or "LIVE" in style for txt, style in badges) and live_count == 0:
                        seen_vids.add(vid)
                        progs.append({
                            "start": now_floor.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "stop": (now_floor + timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "title": {"eng": f"[LIVE] {title}"},
                            "desc": {"eng": f"Live YouTube broadcast on {ch['name']}"},
                            "dvb_content": [144],
                            "images": [{"url": thumb, "type": "poster"}],
                            "new": True,
                        })
                        live_count += 1
                # Legacy videoRenderer / gridVideoRenderer
                for vr_key in ("videoRenderer", "gridVideoRenderer"):
                    for vr in _walk_key(data, vr_key):
                        if not isinstance(vr, dict):
                            continue
                        vid = vr.get("videoId")
                        if not vid or vid in seen_vids:
                            continue
                        title = _extract_text(vr.get("title")).strip()
                        if not title:
                            continue
                        thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
                        desc = _extract_text(vr.get("descriptionSnippet")).strip() or f"YouTube broadcast on {ch['name']}"
                        up = vr.get("upcomingEventData") or {}
                        if up.get("startTime"):
                            try:
                                st_dt = datetime.fromtimestamp(int(up["startTime"]), tz=timezone.utc)
                                if st_dt > now - timedelta(hours=1):
                                    seen_vids.add(vid)
                                    progs.append({
                                        "start": st_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                        "stop": (st_dt + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                        "title": {"eng": f"[UPCOMING] {title}"},
                                        "desc": {"eng": desc},
                                        "dvb_content": [144],
                                        "images": [{"url": thumb, "type": "poster"}],
                                        "new": True,
                                    })
                                    upcoming_count += 1
                            except Exception:
                                pass
                            continue
                        badges = json.dumps(vr.get("badges", []) + vr.get("thumbnailOverlays", []))
                        if ('"style":"LIVE"' in badges or '"label":"LIVE"' in badges or '"BADGE_STYLE_TYPE_LIVE_NOW"' in badges) and live_count == 0:
                            seen_vids.add(vid)
                            progs.append({
                                "start": now_floor.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "stop": (now_floor + timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "title": {"eng": f"[LIVE] {title}"},
                                "desc": {"eng": desc},
                                "dvb_content": [144],
                                "images": [{"url": thumb, "type": "poster"}],
                                "new": True,
                            })
                            live_count += 1
    except Exception as e:
        return ch, [
            {
                "start": now_floor.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "stop": (now_floor + timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "title": {"eng": f"{ch['name']} (YouTube)"},
                "desc": {"eng": f"Could not fetch live status ({e})"},
                "dvb_content": [144],
            }
        ], f"error ({e})"

    if live_count == 0:
        # Fill current window with clean Offline slot (avoiding overlap with first upcoming)
        next_start = now_floor + timedelta(hours=2)
        if progs:
            progs.sort(key=lambda x: x["start"])
            first_up = datetime.fromisoformat(progs[0]["start"].replace("Z", "+00:00"))
            if first_up > now_floor and first_up < next_start:
                next_start = first_up
        if next_start > now_floor:
            progs.insert(
                0,
                {
                    "start": now_floor.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "stop": next_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "title": {"eng": f"{ch['name']} — Offline"},
                    "desc": {"eng": f"No active livestream right now on {ch['name']}."},
                    "dvb_content": [144],
                },
            )

    summary = f"LIVE={live_count}, UPCOMING={upcoming_count}"
    return ch, progs, summary


def main():
    if not EPGHUB_TOKEN:
        print("ERROR: Set EPGHUB_TOKEN env var.", file=sys.stderr)
        sys.exit(1)

    # Read TVH connection from env or EPG Hub settings
    tvh_url = os.environ.get("TVH_URL", "")
    tvh_user = os.environ.get("TVH_USER", "")
    tvh_pass = os.environ.get("TVH_PASS", "")
    if not tvh_url:
        s = httpx.get(f"{EPGHUB_URL}/api/settings", timeout=10).json().get("settings", {})
        tvh_url = s.get("tvh_url", "http://127.0.0.1:9981")
        tvh_user = s.get("tvh_user", "")
        tvh_pass = s.get("tvh_pass", "")

    yt_channels = discover_youtube_channels(tvh_url, tvh_user, tvh_pass)
    print(f"Discovered {len(yt_channels)} YouTube channels in Tvheadend.")
    if not yt_channels:
        sys.exit(0)

    payload_channels = []
    live_total = 0
    up_total = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(scrape_youtube_channel, ch) for ch in yt_channels]
        for fut in as_completed(futs):
            ch, progs, summary = fut.result()
            if "LIVE=1" in summary:
                live_total += 1
            m_up = re.search(r"UPCOMING=(\d+)", summary)
            if m_up:
                up_total += int(m_up.group(1))
            print(f"  - {ch['name']:28s} ({ch['uuid'][:8]}): {summary} ({len(progs)} slots)")
            payload_channels.append({"uuid": ch["uuid"], "programmes": progs})

    resp = httpx.post(
        f"{EPGHUB_URL}/api/v1/epg",
        headers={"Authorization": f"Bearer {EPGHUB_TOKEN}"},
        json={"channels": payload_channels, "dry_run": DRY_RUN},
        timeout=30,
    )
    resp.raise_for_status()
    res = resp.json()
    print(f"\nSummary: {len(yt_channels)} channels ({live_total} LIVE, {up_total} upcoming) -> EPG Hub:", json.dumps(res))


if __name__ == "__main__":
    main()
