from __future__ import annotations

import asyncio
import os
import subprocess
import threading
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set

from .db import Database
from .matching.engine import resolve_mappings
from .models import XmltvChannel, XmltvDocument, XmltvProgramme
from .pipeline.runner import run_pipeline
from .sources.fetcher import fetch_channels_header, fetch_source
from .tvh.client import TvhClient
from .tvh.socket import push_xmltv_batches
from .xmltv.codec import parse_xmltv, parse_xmltv_channels_only, write_xmltv_batches


def _parse_cron_field(expr: str, lo: int, hi: int) -> Set[int]:
    vals: Set[int] = set()
    for part in expr.split(","):
        part = part.strip()
        if not part:
            continue
        step = 1
        if "/" in part:
            part, step_s = part.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError("Invalid cron step")
        if part == "*":
            start, end = lo, hi
        elif "-" in part:
            a, b = part.split("-", 1)
            start, end = int(a), int(b)
        else:
            start = end = int(part)
        if start < lo or end > hi or start > end:
            raise ValueError(f"Cron value out of range {lo}-{hi}: {expr}")
        vals.update(range(start, end + 1, step))
    if not vals:
        raise ValueError(f"Empty cron field: {expr}")
    return vals


def _parse_cron(cron_expr: str):
    parts = cron_expr.strip().split()
    if len(parts) != 5:
        raise ValueError("Cron expression must have 5 fields (min hour dom mon dow)")
    mins = _parse_cron_field(parts[0], 0, 59)
    hours = _parse_cron_field(parts[1], 0, 23)
    doms = _parse_cron_field(parts[2], 1, 31)
    mons = _parse_cron_field(parts[3], 1, 12)
    dows = _parse_cron_field(parts[4], 0, 7)
    if 7 in dows:
        dows.add(0)
        dows.discard(7)
    return mins, hours, doms, mons, dows


def _cron_matches(dt: datetime, parsed) -> bool:
    mins, hours, doms, mons, dows = parsed
    # Python weekday(): Mon=0..Sun=6 -> cron dow: Sun=0, Mon=1..Sat=6
    cron_dow = (dt.weekday() + 1) % 7
    return (
        dt.minute in mins
        and dt.hour in hours
        and dt.day in doms
        and dt.month in mons
        and cron_dow in dows
    )


def next_cron_runs(cron_expr: str, count: int = 3) -> List[str]:
    """Return the next `count` UTC timestamps for a 5-field cron expression."""
    try:
        parsed = _parse_cron(cron_expr)
    except Exception:
        return []
    cur = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
    out: List[str] = []
    # Scan up to 60 days ahead (86400 minutes)
    for _ in range(86400):
        if _cron_matches(cur, parsed):
            out.append(cur.strftime("%Y-%m-%d %H:%M UTC"))
            if len(out) >= count:
                break
        cur += timedelta(minutes=1)
    return out


class HubOrchestrator:
    def __init__(self, db: Database):
        self.db = db
        self._stop_evt = threading.Event()
        self._sched_thread: Optional[threading.Thread] = None
        self._last_fired: Dict[int, str] = {}
        self._last_task_fired: Dict[int, str] = {}
        self._running_locks: Dict[int, threading.Lock] = defaultdict(threading.Lock)
        self._task_locks: Dict[int, threading.Lock] = defaultdict(threading.Lock)
        self._sse_queues: Dict[int, List[asyncio.Queue]] = defaultdict(list)
        self._task_sse_queues: Dict[int, List[asyncio.Queue]] = defaultdict(list)
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._channel_cache: Dict[int, tuple[float, Dict[str, XmltvChannel]]] = {}

    def set_event_loop(self, loop: asyncio.AbstractEventLoop):
        self._loop = loop

    def _scheduler_loop(self):
        while not self._stop_evt.wait(20.0):
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            minute_key = now.strftime("%Y%m%d%H%M")
            for g in self.db.list_grabbers():
                if not g["enabled"] or not g.get("cron"):
                    continue
                if self._last_fired.get(g["id"]) == minute_key:
                    continue
                try:
                    if _cron_matches(now, _parse_cron(g["cron"])):
                        self._last_fired[g["id"]] = minute_key
                        threading.Thread(target=self.run_grabber, args=(g["id"],), daemon=True).start()
                except Exception:
                    pass
            for t in self.db.list_tasks():
                if not t["enabled"] or not (t.get("cron") or "").strip():
                    continue
                if self._last_task_fired.get(t["id"]) == minute_key:
                    continue
                try:
                    if _cron_matches(now, _parse_cron(t["cron"])):
                        self._last_task_fired[t["id"]] = minute_key
                        threading.Thread(target=self.run_task, args=(t["id"],), daemon=True).start()
                except Exception:
                    pass

    def start(self):
        if self._sched_thread is None or not self._sched_thread.is_alive():
            self._stop_evt.clear()
            self._sched_thread = threading.Thread(target=self._scheduler_loop, daemon=True)
            self._sched_thread.start()

    def shutdown(self):
        self._stop_evt.set()

    def reload_schedules(self):
        # Dynamic scheduler reads directly from SQLite on every tick; nothing extra needed.
        pass

    def subscribe_logs(self, grabber_id: int) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=500)
        self._sse_queues[grabber_id].append(q)
        return q

    def unsubscribe_logs(self, grabber_id: int, q: asyncio.Queue):
        if q in self._sse_queues[grabber_id]:
            self._sse_queues[grabber_id].remove(q)

    def subscribe_task_logs(self, task_id: int) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=500)
        self._task_sse_queues[task_id].append(q)
        return q

    def unsubscribe_task_logs(self, task_id: int, q: asyncio.Queue):
        if q in self._task_sse_queues[task_id]:
            self._task_sse_queues[task_id].remove(q)

    def _emit_task_log(self, task_id: int, line: str, buf: List[str]):
        ts = time.strftime("%H:%M:%S")
        msg = f"[{ts}] {line}"
        buf.append(msg)
        if self._loop and self._task_sse_queues.get(task_id):
            for q in list(self._task_sse_queues[task_id]):
                self._loop.call_soon_threadsafe(self._safe_put, q, msg)

    def run_task(self, task_id: int) -> Dict[str, Any]:
        lock = self._task_locks[task_id]
        if not lock.acquire(blocking=False):
            return {"ok": False, "error": "Task is already running"}
        t = self.db.get_task(task_id)
        if not t:
            lock.release()
            return {"ok": False, "error": "Task not found"}
        t0 = time.time()
        logs: List[str] = []
        status = "ok"
        err_msg = None
        try:
            self._emit_task_log(task_id, f"=== Running task '{t['name']}': {t['cmd']} ===", logs)
            env = os.environ.copy()
            env.update({str(k): str(v) for k, v in (t.get("env") or {}).items()})
            proc = subprocess.Popen(
                t["cmd"],
                shell=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                env=env,
            )
            deadline = t0 + int(t.get("timeout_s") or 300)
            timed_out = False
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                self._emit_task_log(task_id, raw_line.rstrip("\r\n"), logs)
                if time.time() > deadline:
                    proc.kill()
                    timed_out = True
                    break
            rc = proc.wait(timeout=5)
            dur = time.time() - t0
            if timed_out:
                status = "error"
                err_msg = f"Timed out after {t.get('timeout_s', 300)}s"
                self._emit_task_log(task_id, f"ERROR: {err_msg}", logs)
            elif rc != 0:
                status = "error"
                err_msg = f"Exited with code {rc}"
                self._emit_task_log(task_id, f"ERROR: {err_msg} ({dur:.2f}s)", logs)
            else:
                self._emit_task_log(task_id, f"=== Completed OK in {dur:.2f}s ===", logs)
            self.db.update_task_run_state(task_id, status, dur, "\n".join(logs))
            return {"ok": status == "ok", "status": status, "duration_s": round(dur, 2), "error": err_msg}
        except Exception as e:
            dur = time.time() - t0
            self._emit_task_log(task_id, f"ERROR: {e}", logs)
            self.db.update_task_run_state(task_id, "error", dur, "\n".join(logs))
            return {"ok": False, "status": "error", "duration_s": round(dur, 2), "error": str(e)}
        finally:
            if self._loop and self._task_sse_queues.get(task_id):
                for q in list(self._task_sse_queues[task_id]):
                    self._loop.call_soon_threadsafe(self._safe_put, q, "__DONE__")
            lock.release()

    def _emit_log(self, grabber_id: int, line: str, buf: List[str]):
        ts = time.strftime("%H:%M:%S")
        msg = f"[{ts}] {line}"
        buf.append(msg)
        if self._loop and self._sse_queues.get(grabber_id):
            for q in list(self._sse_queues[grabber_id]):
                self._loop.call_soon_threadsafe(self._safe_put, q, msg)

    @staticmethod
    def _safe_put(q: asyncio.Queue, item: str):
        try:
            q.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def sync_tvh_cache(self) -> Dict[str, Any]:
        s = self.db.get_settings()
        client = TvhClient(s["tvh_url"], s["tvh_user"], s["tvh_pass"])
        tags = client.fetch_tags()
        channels = client.fetch_channels()
        self.db.save_tvh_cache(channels, tags)
        return {"ok": True, "channels": len(channels), "tags": len(tags)}

    def test_fetch(self, grabber_id: int) -> Dict[str, Any]:
        g = self.db.get_grabber(grabber_id)
        if not g:
            raise ValueError("Grabber not found")
        t0 = time.time()
        res = fetch_source(g["kind"], g["target"], headers=g["headers"], timeout_s=g["timeout_s"])
        doc = parse_xmltv(res.raw_bytes)
        self._channel_cache[grabber_id] = (time.time(), doc.channels)
        sample_channels = [
            {"id": c.id, "names": c.display_names, "lcn": c.lcn}
            for c in list(doc.channels.values())[:15]
        ]
        return {
            "ok": True,
            "elapsed_s": round(time.time() - t0, 2),
            "compression": res.compression,
            "source_bytes": res.source_bytes,
            "xml_bytes": len(res.raw_bytes),
            "channels": len(doc.channels),
            "programmes": len(doc.programmes),
            "info": res.info,
            "sample_channels": sample_channels,
        }

    def preview_mapping(
        self, grabber_id: int, rule_override: Optional[Dict[str, Any]] = None, force_refresh: bool = False
    ) -> Dict[str, Any]:
        g = self.db.get_grabber(grabber_id)
        if not g:
            raise ValueError("Grabber not found")
        tvh_channels = self.db.get_tvh_channels()
        if not tvh_channels:
            try:
                self.sync_tvh_cache()
                tvh_channels = self.db.get_tvh_channels()
            except Exception:
                pass
        cached = self._channel_cache.get(grabber_id)
        if cached and not force_refresh and (time.time() - cached[0] < 900):
            xmltv_channels = cached[1]
        else:
            header_bytes = fetch_channels_header(
                g["kind"], g["target"], headers=g["headers"], timeout_s=g["timeout_s"]
            )
            xmltv_channels = parse_xmltv_channels_only(header_bytes)
            self._channel_cache[grabber_id] = (time.time(), xmltv_channels)
        rule = rule_override or g["match_rule"]
        overrides = self.db.get_overrides(grabber_id)
        rows = resolve_mappings(xmltv_channels, tvh_channels, rule, overrides)
        counts = defaultdict(int)
        covered_tvh = set()
        for r in rows:
            counts[r["status"]] += 1
            for u in r.get("tvh_uuids") or []:
                covered_tvh.add(u)
        scoped_tags = set(rule.get("tag_uuids") or [])
        scoped_tvh_total = (
            sum(1 for c in tvh_channels if set(c.get("tags") or []) & scoped_tags)
            if scoped_tags
            else len(tvh_channels)
        )
        return {
            "ok": True,
            "grabber_id": grabber_id,
            "total_xmltv_channels": len(xmltv_channels),
            "total_tvh_channels": scoped_tvh_total,
            "tvh_covered": len(covered_tvh),
            "counts": dict(counts),
            "rows": rows,
        }

    def run_grabber(self, grabber_id: int, dry_run: bool = False) -> Dict[str, Any]:
        lock = self._running_locks[grabber_id]
        if not lock.acquire(blocking=False):
            return {"ok": False, "error": "Grabber is already running"}

        g = self.db.get_grabber(grabber_id)
        if not g:
            lock.release()
            return {"ok": False, "error": "Grabber not found"}

        run_id = self.db.create_run_log(grabber_id, g["name"])
        logs: List[str] = []
        stage = "fetch"
        progs_in = 0
        progs_out = 0
        matched_cnt = 0
        unmatched_cnt = 0

        try:
            self._emit_log(grabber_id, f"=== Starting grabber '{g['name']}' ({g['kind']}: {g['target']}) ===", logs)

            # 1. Fetch & auto-decompress
            res = fetch_source(g["kind"], g["target"], headers=g["headers"], timeout_s=g["timeout_s"])
            self._emit_log(grabber_id, f"Fetched: {res.info}", logs)

            # 2. Parse XMLTV
            stage = "parse"
            doc = parse_xmltv(res.raw_bytes)
            progs_in = len(doc.programmes)
            self._emit_log(grabber_id, f"Parsed {len(doc.channels)} channels, {progs_in} programmes", logs)

            # 3. Post-processor pipeline (runs BEFORE matching so scripts see original IDs)
            stage = "postproc"
            steps = self.db.list_postprocs(grabber_id=grabber_id, include_global=True)
            if any(s["enabled"] for s in steps):
                doc = run_pipeline(doc, steps, grabber_name=g["name"], log_cb=lambda m: self._emit_log(grabber_id, m, logs))
            else:
                self._emit_log(grabber_id, "No enabled post-processors; skipping pipeline.", logs)

            # 4. Ensure TVH channel cache
            stage = "match"
            tvh_channels = self.db.get_tvh_channels()
            if not tvh_channels:
                try:
                    sync_res = self.sync_tvh_cache()
                    tvh_channels = self.db.get_tvh_channels()
                    self._emit_log(grabber_id, f"Synced TVH cache: {sync_res['channels']} channels, {sync_res['tags']} tags", logs)
                except Exception as se:
                    self._emit_log(grabber_id, f"Warning: TVH cache sync failed ({se})", logs)

            overrides = self.db.get_overrides(grabber_id)
            rows = resolve_mappings(doc.channels, tvh_channels, g["match_rule"], overrides)
            self.db.save_mappings(grabber_id, rows)

            id_to_uuids: Dict[str, List[str]] = {}
            tvh_by_uuid = {c["uuid"]: c for c in tvh_channels}
            for r in rows:
                uuids = r.get("tvh_uuids") or ([r["tvh_uuid"]] if r.get("tvh_uuid") else [])
                if uuids and r["status"] in ("matched", "fuzzy", "override"):
                    id_to_uuids[r["xmltv_id"]] = uuids
                    matched_cnt += len(uuids)
                else:
                    unmatched_cnt += 1
            self._emit_log(grabber_id, f"Mapping resolved: {matched_cnt} TVH channels matched ({len(id_to_uuids)} XMLTV sources), {unmatched_cnt} unmatched/ambiguous/ignored", logs)

            # 5. Rewrite channel IDs to deterministic TVH UUIDs (fanning out across SD/HD/50FPS/UHD variants)
            stage = "rewrite"
            out_doc = XmltvDocument()
            for xid, uuids in id_to_uuids.items():
                orig = doc.channels.get(xid)
                for uuid in uuids:
                    ch_meta = tvh_by_uuid.get(uuid)
                    out_doc.channels[uuid] = XmltvChannel(
                        id=uuid,
                        display_names=[ch_meta["name"]] if ch_meta else (orig.display_names if orig else [uuid]),
                        lcn=str(int(ch_meta["number"])) if (ch_meta and ch_meta.get("number")) else (orig.lcn if orig else None),
                        icon=(ch_meta.get("icon") if ch_meta else None) or (orig.icon if orig else None),
                    )
            for p in doc.programmes:
                uuids = id_to_uuids.get(p.channel)
                if not uuids:
                    continue
                for uuid in uuids:
                    out_doc.programmes.append(
                        XmltvProgramme(
                            channel=uuid,
                            start=p.start,
                            stop=p.stop,
                            titles=p.titles,
                            subtitles=p.subtitles,
                            descs=p.descs,
                            categories=p.categories,
                            episode_num_xmltv_ns=p.episode_num_xmltv_ns,
                            episode_num_onscreen=p.episode_num_onscreen,
                            credits=p.credits,
                            images=p.images,
                            rating=p.rating,
                            date=p.date,
                            is_new=p.is_new,
                            previously_shown=p.previously_shown,
                        )
                    )
            progs_out = len(out_doc.programmes)
            self._emit_log(grabber_id, f"Rewrote {len(out_doc.channels)} UUID channels, {progs_out} programmes", logs)

            # 6. Push in batches to xmltv.sock & enforce deterministic 1:1 TVH epggrab bindings
            stage = "push"
            settings = self.db.get_settings()
            if dry_run:
                self._emit_log(grabber_id, "Dry run enabled — skipping socket push.", logs)
            elif out_doc.channels:
                batch_size = int(settings.get("batch_size", "50"))
                batches = write_xmltv_batches(out_doc, batch_size=batch_size)
                b_cnt, b_bytes = push_xmltv_batches(settings["xmltv_sock"], batches)
                self._emit_log(grabber_id, f"Pushed {b_cnt} batch(es) ({b_bytes / 1024:.1f} KB) to {settings['xmltv_sock']}", logs)

                if settings.get("enforce_tvh_bindings", "1") == "1":
                    try:
                        client = TvhClient(settings["tvh_url"], settings["tvh_user"], settings["tvh_pass"])
                        checked, updated = client.enforce_epggrab_bindings(set(out_doc.channels.keys()))
                        self._emit_log(grabber_id, f"TVH epggrab 1:1 bindings: {checked} checked, {updated} updated", logs)
                    except Exception as be:
                        self._emit_log(grabber_id, f"Warning enforcing TVH bindings: {be}", logs)

                if settings.get("trigger_tvh_rerun", "0") == "1":
                    try:
                        client = TvhClient(settings["tvh_url"], settings["tvh_user"], settings["tvh_pass"])
                        client.trigger_internal_rerun()
                        self._emit_log(grabber_id, "Triggered TVH internal grabber rerun.", logs)
                    except Exception as re_err:
                        self._emit_log(grabber_id, f"Warning triggering TVH rerun: {re_err}", logs)
            else:
                self._emit_log(grabber_id, "No matched channels to push.", logs)

            stage = "done"
            self._emit_log(grabber_id, "=== Run completed successfully ===", logs)
            log_text = "\n".join(logs)
            self.db.finish_run_log(
                run_id, stage, "ok", progs_in, progs_out, matched_cnt, unmatched_cnt, None, log_text
            )
            self.db.update_grabber_run_state(grabber_id, "ok", log_text)
            return {
                "ok": True,
                "run_id": run_id,
                "programmes_in": progs_in,
                "programmes_out": progs_out,
                "channels_matched": matched_cnt,
                "unmatched": unmatched_cnt,
            }

        except Exception as e:
            self._emit_log(grabber_id, f"ERROR at stage '{stage}': {e}", logs)
            log_text = "\n".join(logs)
            self.db.finish_run_log(
                run_id, stage, "error", progs_in, progs_out, matched_cnt, unmatched_cnt, str(e), log_text
            )
            self.db.update_grabber_run_state(grabber_id, "error", log_text)
            return {"ok": False, "run_id": run_id, "stage": stage, "error": str(e)}
        finally:
            if self._loop and self._sse_queues.get(grabber_id):
                for q in list(self._sse_queues[grabber_id]):
                    self._loop.call_soon_threadsafe(self._safe_put, q, "__DONE__")
            lock.release()
