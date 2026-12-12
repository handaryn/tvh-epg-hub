from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional, Tuple

import requests
from requests.auth import HTTPBasicAuth, HTTPDigestAuth


class TvhClient:
    """Client for Tvheadend's HTTP JSON API (Digest + Basic auth compatible)."""

    def __init__(self, base_url: str, username: str = "", password: str = "", timeout: int = 20):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self._session = requests.Session()
        if username:
            self._session.auth = HTTPDigestAuth(username, password)

    def _request(self, method: str, path: str, **kwargs) -> requests.Response:
        url = f"{self.base_url}{path}"
        kwargs.setdefault("timeout", self.timeout)
        resp = self._session.request(method, url, **kwargs)
        if resp.status_code == 401 and self.username:
            # Fallback to Basic Auth if TVH is configured with basic auth
            self._session.auth = HTTPBasicAuth(self.username, self.password)
            resp = self._session.request(method, url, **kwargs)
        resp.raise_for_status()
        return resp

    def ping(self) -> Dict[str, Any]:
        try:
            r = self._request("GET", "/api/serverinfo")
            info = r.json()
            return {"ok": True, "version": info.get("sw_version", "unknown"), "name": info.get("name", "Tvheadend")}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def fetch_tags(self) -> List[Dict[str, Any]]:
        r = self._request("GET", "/api/channeltag/grid", params={"limit": 1000})
        entries = r.json().get("entries", [])
        return [{"uuid": e["uuid"], "name": e.get("name", "")} for e in entries if e.get("uuid")]

    def fetch_channels(self) -> List[Dict[str, Any]]:
        r = self._request("GET", "/api/channel/grid", params={"limit": 5000})
        entries = r.json().get("entries", [])
        channels = []
        for e in entries:
            if not e.get("uuid"):
                continue
            num = e.get("number")
            try:
                num_f = float(num) if num not in (None, "", 0, "0") else None
            except (TypeError, ValueError):
                num_f = None
            channels.append(
                {
                    "uuid": e["uuid"],
                    "name": e.get("name", ""),
                    "number": num_f,
                    "tags": e.get("tags", []) or [],
                    "tvg_id": e.get("epggrab_id") or e.get("tvg_id") or None,
                    "icon": e.get("icon_public_url") or e.get("icon") or None,
                    "enabled": bool(e.get("enabled", True)),
                }
            )
        return channels

    def fetch_epggrab_channels(self) -> List[Dict[str, Any]]:
        r = self._request("GET", "/api/epggrab/channel/grid", params={"limit": 5000})
        return r.json().get("entries", [])

    def enforce_epggrab_bindings(self, uuid_set: set[str]) -> Tuple[int, int]:
        """
        Deterministic 1:1 channel binding:
        For every TVH epggrab/channel whose id matches one of our pushed TVH channel UUIDs,
        ensure its `channels` list is strictly `[uuid]` instead of relying on TVH name auto-map.
        Returns (checked, updated).
        """
        if not uuid_set:
            return 0, 0
        entries = self.fetch_epggrab_channels()
        updates = []
        checked = 0
        for e in entries:
            xmltv_id = e.get("id")
            if xmltv_id in uuid_set:
                checked += 1
                current = e.get("channels") or []
                if current != [xmltv_id]:
                    updates.append({"uuid": e["uuid"], "channels": [xmltv_id]})
        if updates:
            # Batch idnode/save in chunks of 100
            for i in range(0, len(updates), 100):
                chunk = updates[i : i + 100]
                self._request("POST", "/api/idnode/save", data={"node": json.dumps(chunk)})
        return checked, len(updates)

    def trigger_internal_rerun(self) -> str:
        r = self._request("POST", "/api/epggrab/internal/rerun", data={"rerun": 1})
        return r.text.strip()

    def fetch_epg_coverage(self, limit: int = 2000) -> Dict[str, Any]:
        """Return hours-ahead EPG coverage summary from TVH's live EPG grid."""
        now = time.time()
        try:
            r = self._request("GET", "/api/epg/events/grid", params={"limit": limit})
            entries = r.json().get("entries", [])
            per_channel: Dict[str, float] = {}
            for ev in entries:
                cuuid = ev.get("channelUuid")
                stop = ev.get("stop", 0)
                if cuuid and stop > per_channel.get(cuuid, 0):
                    per_channel[cuuid] = stop
            hours = {k: max(0.0, round((v - now) / 3600.0, 1)) for k, v in per_channel.items()}
            return {
                "ok": True,
                "channels_with_epg": len(hours),
                "avg_hours_ahead": round(sum(hours.values()) / len(hours), 1) if hours else 0.0,
                "max_hours_ahead": max(hours.values()) if hours else 0.0,
                "per_channel": hours,
            }
        except Exception as e:
            return {"ok": False, "error": str(e), "channels_with_epg": 0, "avg_hours_ahead": 0.0}
