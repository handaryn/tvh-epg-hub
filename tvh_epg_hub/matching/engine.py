from __future__ import annotations

import re
import unicodedata
from typing import Any, Dict, List, Optional, Tuple

from rapidfuzz import fuzz, process

from ..models import XmltvChannel

_QUAL_RE = re.compile(
    r"\b(hd|sd|fhd|uhd|4k|8k|hevc|50fps|60fps|hdr|uk|us|ie|eu|tv)\b|\([^)]*\)|\[[^\]]*\]",
    re.IGNORECASE,
)
_PREFIX_RE = re.compile(r"^(uk|us|ie|de|fr|es|it|nl|pl)\s*:\s*", re.IGNORECASE)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9+]+")


def normalize_name(name: str) -> str:
    """NFKD fold, lowercase, strip country prefixes / quality suffixes / parens, fold leading zeros & sport(s), drop non-alnum."""
    s = unicodedata.normalize("NFKD", name or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.lower().strip()
    s = _PREFIX_RE.sub("", s)
    s = _QUAL_RE.sub(" ", s)
    s = re.sub(r"\bsports\b", "sport", s)
    s = re.sub(r"\b0+(\d+)\b", r"\1", s)
    s = _NON_ALNUM_RE.sub("", s)
    return s


def _match_single_key(
    key: str,
    xch: XmltvChannel,
    candidates: List[Dict[str, Any]],
    idx_tvg: Dict[str, List[Dict[str, Any]]],
    idx_num: Dict[float, List[Dict[str, Any]]],
    idx_exact: Dict[str, List[Dict[str, Any]]],
    idx_ci: Dict[str, List[Dict[str, Any]]],
    idx_norm: Dict[str, List[Dict[str, Any]]],
    fuzzy_choices: Dict[str, str],
    name_mode: str,
    fuzzy_threshold: int,
    allow_variants: bool = True,
) -> Tuple[List[str], float, str]:
    """
    Match a single key against candidate TVH channels.
    Returns (list_of_tvh_uuids, score, status_hint) where status_hint is 'matched' | 'ambiguous' | 'unmatched'.
    When allow_variants=True, multiple TVH channels sharing the exact same normalized name
    (e.g., Sky Sports Football HD + HD 50FPS + UHD + SD) all receive the same EPG!
    """
    def _all_same_variant(hits: List[Dict[str, Any]]) -> bool:
        if not allow_variants or len(hits) <= 1:
            return False
        norms = {normalize_name(h.get("name") or "") for h in hits}
        return len(norms) == 1 and "" not in norms

    if key == "tvg_id":
        k = (xch.id or "").strip().casefold()
        if not k:
            return [], 0.0, "unmatched"
        hits = idx_tvg.get(k, [])
        if len(hits) == 1 or _all_same_variant(hits):
            return [h["uuid"] for h in hits], 100.0, "matched"
        if len(hits) > 1:
            return [], 100.0, "ambiguous"
        return [], 0.0, "unmatched"

    if key == "number":
        for num in xch.numeric_candidates():
            hits = idx_num.get(num, [])
            if len(hits) == 1 or _all_same_variant(hits):
                return [h["uuid"] for h in hits], 100.0, "matched"
            if len(hits) > 1:
                return [], 100.0, "ambiguous"
        return [], 0.0, "unmatched"

    if key == "name":
        names = [n.strip() for n in xch.display_names if n and n.strip()]
        if not names:
            names = [xch.id]

        if name_mode == "exact":
            for n in names:
                hits = idx_exact.get(n, [])
                if len(hits) == 1:
                    return [hits[0]["uuid"]], 100.0, "matched"
                if len(hits) > 1:
                    return [], 100.0, "ambiguous"
            return [], 0.0, "unmatched"

        # Case-insensitive exact match first (scores 100 so HD beats SD if both XMLTV exist)
        # If allow_variants, also include sibling quality variants (HD/50FPS/UHD/SD) of the same normalized channel
        for n in names:
            ci = n.casefold()
            hits = idx_ci.get(ci, [])
            if len(hits) == 1:
                if allow_variants:
                    nk = normalize_name(n)
                    sibs = idx_norm.get(nk, []) if nk else hits
                    uuids = list(dict.fromkeys([hits[0]["uuid"]] + [s["uuid"] for s in sibs]))
                    return uuids, 100.0, "matched"
                return [hits[0]["uuid"]], 100.0, "matched"

        # Normalized match (strips HD/SD/FHD/UHD/4K/50FPS/UK: prefixes, preserves +1)
        for n in names:
            nk = normalize_name(n)
            if not nk:
                continue
            hits = idx_norm.get(nk, [])
            if len(hits) == 1 or _all_same_variant(hits):
                return [h["uuid"] for h in hits], 98.0, "matched"
            if len(hits) > 1:
                return [], 98.0, "ambiguous"

        if name_mode == "normalized":
            return [], 0.0, "unmatched"

        # Fuzzy mode via RapidFuzz token_set_ratio
        if not fuzzy_choices:
            return [], 0.0, "unmatched"
        best_uuids: List[str] = []
        best_score = 0.0
        tied = False
        for n in names:
            nk = normalize_name(n)
            if not nk:
                continue
            results = process.extract(
                nk,
                fuzzy_choices,
                scorer=fuzz.token_set_ratio,
                limit=5,
            )
            if not results:
                continue
            top_score = float(results[0][1])
            if top_score < fuzzy_threshold:
                continue
            top_hits = [r for r in results if abs(float(r[1]) - top_score) < 0.5]
            top_norms = {r[0] for r in top_hits}
            if len(top_norms) > 1:
                if top_score >= best_score:
                    best_score = top_score
                    best_uuids = []
                    tied = True
                continue
            if top_score > best_score:
                best_score = top_score
                best_uuids = list(dict.fromkeys(r[2] for r in top_hits))
                tied = False
        if tied and not best_uuids:
            return [], best_score, "ambiguous"
        if best_uuids:
            return best_uuids, round(best_score, 1), "matched"
        return [], 0.0, "unmatched"

    return [], 0.0, "unmatched"


def resolve_mappings(
    xmltv_channels: Dict[str, XmltvChannel],
    tvh_channels: List[Dict[str, Any]],
    match_rule: Dict[str, Any],
    overrides: Dict[str, Optional[str]],
) -> List[Dict[str, Any]]:
    """
    Tag-scoped deterministic channel matcher with quality-variant fan-out (SD/HD/50FPS/UHD/4K).
    Returns list of rows:
      {xmltv_id, xmltv_name, tvh_uuid, tvh_name, tvh_uuids, method, score, status}
    Statuses: 'override', 'ignored', 'matched', 'fuzzy', 'ambiguous', 'conflict', 'unmatched'
    """
    tag_uuids = set(match_rule.get("tag_uuids") or [])
    keys = match_rule.get("keys") or ["tvg_id", "number", "name"]
    name_mode = match_rule.get("name_mode") or "normalized"
    fuzzy_threshold = int(match_rule.get("fuzzy_threshold", 88))
    require_all = bool(match_rule.get("require_all", False))
    allow_variants = bool(match_rule.get("allow_variants", True))

    tvh_by_uuid = {c["uuid"]: c for c in tvh_channels}

    # 1. Scope candidates by channel tags (empty tag list => all channels)
    if tag_uuids:
        candidates = [c for c in tvh_channels if set(c.get("tags") or []) & tag_uuids]
    else:
        candidates = list(tvh_channels)

    # 2. Build fast lookup indices over scoped candidates
    idx_tvg: Dict[str, List[Dict[str, Any]]] = {}
    idx_num: Dict[float, List[Dict[str, Any]]] = {}
    idx_exact: Dict[str, List[Dict[str, Any]]] = {}
    idx_ci: Dict[str, List[Dict[str, Any]]] = {}
    idx_norm: Dict[str, List[Dict[str, Any]]] = {}
    fuzzy_choices: Dict[str, str] = {}

    for c in candidates:
        if c.get("tvg_id"):
            idx_tvg.setdefault(str(c["tvg_id"]).strip().casefold(), []).append(c)
        idx_tvg.setdefault(c["uuid"].casefold(), []).append(c)
        if c.get("number") is not None:
            try:
                idx_num.setdefault(float(c["number"]), []).append(c)
            except (TypeError, ValueError):
                pass
        cname = (c.get("name") or "").strip()
        if cname:
            idx_exact.setdefault(cname, []).append(c)
            idx_ci.setdefault(cname.casefold(), []).append(c)
            nk = normalize_name(cname)
            if nk:
                idx_norm.setdefault(nk, []).append(c)
                fuzzy_choices[c["uuid"]] = nk

    results: List[Dict[str, Any]] = []

    def _fmt_names(uuids: List[str]) -> str:
        return " + ".join(tvh_by_uuid[u]["name"] for u in uuids if u in tvh_by_uuid)

    for xid, xch in xmltv_channels.items():
        xname = xch.primary_name()

        # Check manual override first
        if xid in overrides:
            ov_uuid = overrides[xid]
            if ov_uuid is None or ov_uuid == "":
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": None,
                        "tvh_uuids": [],
                        "tvh_name": None,
                        "method": "override",
                        "score": 100.0,
                        "status": "ignored",
                    }
                )
            else:
                ch = tvh_by_uuid.get(ov_uuid)
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": ov_uuid,
                        "tvh_uuids": [ov_uuid],
                        "tvh_name": ch["name"] if ch else "(unknown UUID)",
                        "method": "override",
                        "score": 100.0,
                        "status": "override",
                    }
                )
            continue

        if require_all:
            agreed_sets: List[set[str]] = []
            min_score = 100.0
            ambiguous = False
            for k in keys:
                us, sc, st = _match_single_key(
                    k, xch, candidates, idx_tvg, idx_num, idx_exact, idx_ci, idx_norm, fuzzy_choices, name_mode, fuzzy_threshold, allow_variants
                )
                if st == "ambiguous":
                    ambiguous = True
                    break
                if not us:
                    agreed_sets = []
                    break
                agreed_sets.append(set(us))
                min_score = min(min_score, sc)
            common = list(set.intersection(*agreed_sets)) if agreed_sets else []
            if ambiguous:
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": None,
                        "tvh_uuids": [],
                        "tvh_name": None,
                        "method": "+".join(keys),
                        "score": 0.0,
                        "status": "ambiguous",
                    }
                )
            elif common:
                status = "fuzzy" if min_score < 98.0 else "matched"
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": common[0],
                        "tvh_uuids": common,
                        "tvh_name": _fmt_names(common),
                        "method": "+".join(keys),
                        "score": min_score,
                        "status": status,
                    }
                )
            else:
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": None,
                        "tvh_uuids": [],
                        "tvh_name": None,
                        "method": "none",
                        "score": 0.0,
                        "status": "unmatched",
                    }
                )
        else:
            matched_row = None
            saw_ambiguous = False
            ambig_method = ""
            for k in keys:
                us, sc, st = _match_single_key(
                    k, xch, candidates, idx_tvg, idx_num, idx_exact, idx_ci, idx_norm, fuzzy_choices, name_mode, fuzzy_threshold, allow_variants
                )
                if st == "matched" and us:
                    status = "fuzzy" if (k == "name" and name_mode == "fuzzy" and sc < 98.0) else "matched"
                    matched_row = {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": us[0],
                        "tvh_uuids": us,
                        "tvh_name": _fmt_names(us),
                        "method": f"{k}:{name_mode}" if k == "name" else k,
                        "score": sc,
                        "status": status,
                    }
                    break
                elif st == "ambiguous":
                    saw_ambiguous = True
                    ambig_method = f"{k}:{name_mode}" if k == "name" else k
            if matched_row:
                results.append(matched_row)
            elif saw_ambiguous:
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": None,
                        "tvh_uuids": [],
                        "tvh_name": None,
                        "method": ambig_method,
                        "score": 0.0,
                        "status": "ambiguous",
                    }
                )
            else:
                results.append(
                    {
                        "xmltv_id": xid,
                        "xmltv_name": xname,
                        "tvh_uuid": None,
                        "tvh_uuids": [],
                        "tvh_name": None,
                        "method": "none",
                        "score": 0.0,
                        "status": "unmatched",
                    }
                )

    # 3. Per-UUID uniqueness check: if two XMLTV IDs claim the same TVH UUID, highest score wins (overrides win)
    winners: Dict[str, Tuple[int, Tuple[int, float]]] = {}
    for idx, row in enumerate(results):
        if row["status"] == "ignored":
            continue
        rank = (1 if row["status"] == "override" else 0, row["score"])
        for uid in list(row.get("tvh_uuids") or []):
            if uid not in winners or rank > winners[uid][1]:
                winners[uid] = (idx, rank)

    for idx, row in enumerate(results):
        if row["status"] not in ("matched", "fuzzy", "override"):
            continue
        kept = [uid for uid in row.get("tvh_uuids", []) if winners.get(uid, (-1, (0, 0)))[0] == idx]
        if kept:
            row["tvh_uuids"] = kept
            row["tvh_uuid"] = kept[0]
            row["tvh_name"] = _fmt_names(kept)
        else:
            row["status"] = "conflict"
            row["tvh_uuid"] = None
            row["tvh_uuids"] = []

    return results
