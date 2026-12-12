from __future__ import annotations

import hashlib
import secrets
from typing import Any, Dict, List

from ..db import Database
from ..models import JsonEpgPayload, XmltvChannel, XmltvDocument, XmltvProgramme
from ..pipeline.runner import run_pipeline
from ..tvh.client import TvhClient
from ..tvh.socket import push_xmltv_batches
from ..xmltv.codec import DVB_CODE_TO_NAME, iso_to_xmltv_time, write_xmltv_batches


def hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def generate_token() -> tuple[str, str, str]:
    """Return (raw_token, token_hash, token_prefix)."""
    raw = "epghub_" + secrets.token_urlsafe(32)
    return raw, hash_token(raw), raw[:14] + "..."


def ingest_json_epg(db: Database, payload: JsonEpgPayload, token_label: str) -> Dict[str, Any]:
    """
    DeltaMikeCharlie's JSON EPG Ingestion:
    - Direct 1:1 channel mapping via TVH channel UUID (validated against tvh_channel_cache)
    - Zero fuzzy matching
    - Supports multilingual title/subtitle/desc, episode xmltv_ns + onscreen, cast/credits, images, DVB content codes
    - Optional pass through global post-processor pipeline
    - Batched push to xmltv.sock + deterministic TVH epggrab channel binding
    """
    tvh_channels = {c["uuid"]: c for c in db.get_tvh_channels()}
    doc = XmltvDocument()
    rejected: List[Dict[str, Any]] = []
    accepted = 0

    for ch_in in payload.channels:
        uuid = ch_in.uuid.strip()
        if tvh_channels and uuid not in tvh_channels:
            rejected.append({"uuid": uuid, "reason": "UUID not found in Tvheadend channel cache"})
            continue
        ch_meta = tvh_channels.get(uuid, {"name": uuid, "number": None, "icon": None})
        doc.channels[uuid] = XmltvChannel(
            id=uuid,
            display_names=[ch_meta["name"]],
            lcn=str(int(ch_meta["number"])) if ch_meta.get("number") else None,
            icon=ch_meta.get("icon"),
        )
        for p in ch_in.programmes:
            titles = p.title if isinstance(p.title, dict) else {"en": p.title}
            subtitles = (
                (p.subtitle if isinstance(p.subtitle, dict) else {"en": p.subtitle})
                if p.subtitle
                else {}
            )
            descs = (p.desc if isinstance(p.desc, dict) else {"en": p.desc}) if p.desc else {}

            cats = list(p.genre)
            for code in p.dvb_content:
                dvb_name = DVB_CODE_TO_NAME.get(code)
                if dvb_name and dvb_name not in cats:
                    cats.append(dvb_name)

            xmltv_ns = None
            onscreen = None
            if p.episode:
                onscreen = p.episode.onscreen
                if p.episode.season is not None or p.episode.episode is not None:
                    s = f"{p.episode.season - 1}" if p.episode.season is not None else ""
                    e = f"{p.episode.episode - 1}" if p.episode.episode is not None else ""
                    part = ""
                    if p.episode.part is not None:
                        part = f"{p.episode.part - 1}"
                        if p.episode.total_parts:
                            part += f"/{p.episode.total_parts}"
                    xmltv_ns = f"{s}.{e}.{part}"

            credits_dict: Dict[str, List[Dict[str, str]]] = {}
            if p.credits:
                if p.credits.actor:
                    credits_dict["actor"] = [
                        {"name": a.name, **({"role": a.role} if a.role else {})} for a in p.credits.actor
                    ]
                for role in ("director", "writer", "presenter", "producer"):
                    vals = getattr(p.credits, role, [])
                    if vals:
                        credits_dict[role] = [{"name": n} for n in vals]

            images = [{"url": im.url, "type": im.type} for im in p.images]
            rating = {"system": p.rating.system or "", "value": p.rating.value} if p.rating else None

            doc.programmes.append(
                XmltvProgramme(
                    channel=uuid,
                    start=iso_to_xmltv_time(p.start),
                    stop=iso_to_xmltv_time(p.stop) if p.stop else None,
                    titles=titles,
                    subtitles=subtitles,
                    descs=descs,
                    categories=cats,
                    episode_num_xmltv_ns=xmltv_ns,
                    episode_num_onscreen=onscreen,
                    credits=credits_dict,
                    images=images,
                    rating=rating,
                    date=str(p.year) if p.year else None,
                    is_new=p.new,
                    previously_shown=p.previously_shown,
                )
            )
            accepted += 1

    if payload.run_pipeline and doc.programmes:
        global_steps = [s for s in db.list_postprocs(None) if s["grabber_id"] is None]
        if global_steps:
            doc = run_pipeline(doc, global_steps, grabber_name="json-ingest")

    pushed_batches = 0
    pushed_bytes = 0
    push_error = None
    if not payload.dry_run and doc.channels:
        settings = db.get_settings()
        batch_size = int(settings.get("batch_size", "50"))
        batches = write_xmltv_batches(doc, batch_size=batch_size)
        try:
            pushed_batches, pushed_bytes = push_xmltv_batches(settings["xmltv_sock"], batches)
            if settings.get("enforce_tvh_bindings", "1") == "1":
                client = TvhClient(settings["tvh_url"], settings["tvh_user"], settings["tvh_pass"])
                try:
                    client.enforce_epggrab_bindings(set(doc.channels.keys()))
                except Exception:
                    pass
        except Exception as e:
            push_error = str(e)

    db.log_json_ingest(
        token_label=token_label,
        channels_count=len(doc.channels),
        programmes_accepted=accepted,
        rejected=rejected,
        error=push_error,
    )

    return {
        "ok": push_error is None,
        "accepted": accepted,
        "channels_accepted": len(doc.channels),
        "rejected": rejected,
        "pushed_batches": pushed_batches,
        "pushed_bytes": pushed_bytes,
        "dry_run": payload.dry_run,
        "error": push_error,
    }
