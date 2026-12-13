from __future__ import annotations

import asyncio
import base64
import hmac
import os
import threading
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse
from pydantic import BaseModel

from .db import Database
from .ingest.json_epg import generate_token, hash_token, ingest_json_epg
from .models import GrabberIn, JsonEpgPayload, MatchRuleIn, PostProcIn
from .pipeline.runner import test_step_sample
from .scheduler import HubOrchestrator, next_cron_runs
from .tvh.client import TvhClient
from .tvh.socket import socket_status

WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
SCRIPTS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts")


class OverrideIn(BaseModel):
    xmltv_id: str
    tvh_uuid: Optional[str] = None  # None => ignore; "__CLEAR__" => remove override


class ReorderIn(BaseModel):
    ordered_ids: List[int]


class StepTestIn(BaseModel):
    sample_xml: str


class TokenIn(BaseModel):
    label: str


class ScriptTaskIn(BaseModel):
    name: str
    cmd: str
    cron: str = ""
    timeout_s: int = 300
    env: Dict[str, str] = {}
    enabled: bool = True


def create_app(db_path: Optional[str] = None) -> FastAPI:
    db = Database(db_path) if db_path else Database()
    orch = HubOrchestrator(db)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        orch.set_event_loop(asyncio.get_running_loop())
        orch.start()
        yield
        orch.shutdown()

    app = FastAPI(title="TVH EPG Hub", version="1.0.0", lifespan=lifespan)
    app.state.db = db
    app.state.orch = orch

    # --- Optional HTTP Basic Auth for Admin WebUI & API ---
    # Active whenever EPGHUB_PASS is set in the environment.
    # /api/v1/epg uses its own SHA-256 Bearer token auth and is exempt.
    @app.middleware("http")
    async def admin_basic_auth(request: Request, call_next):
        req_pass = os.environ.get("EPGHUB_PASS", "")
        if req_pass and request.url.path != "/api/v1/epg":
            req_user = os.environ.get("EPGHUB_USER", "admin")
            auth = request.headers.get("authorization", "")
            ok = False
            if auth.lower().startswith("basic "):
                try:
                    decoded = base64.b64decode(auth.split(" ", 1)[1].strip()).decode("utf-8")
                    u, p = decoded.split(":", 1)
                    ok = hmac.compare_digest(u, req_user) and hmac.compare_digest(p, req_pass)
                except Exception:
                    ok = False
            if not ok:
                return Response(
                    content="Authentication required",
                    status_code=401,
                    headers={"WWW-Authenticate": 'Basic realm="TVH EPG Hub"'},
                )
        return await call_next(request)

    # --- UI ---
    @app.get("/", response_class=HTMLResponse)
    async def index():
        with open(os.path.join(WEB_DIR, "index.html"), "r", encoding="utf-8") as f:
            return HTMLResponse(f.read())

    # --- Dashboard & Status ---
    @app.get("/api/status")
    async def api_status():
        s = db.get_settings()
        client = TvhClient(s["tvh_url"], s["tvh_user"], s["tvh_pass"], timeout=5)
        tvh = await asyncio.to_thread(client.ping)
        sock = socket_status(s.get("xmltv_sock", ""))
        grabbers = db.list_grabbers()
        for g in grabbers:
            g["next_runs"] = next_cron_runs(g["cron"], 3) if g["enabled"] else []
        coverage = await asyncio.to_thread(client.fetch_epg_coverage, 1500) if tvh.get("ok") else {"ok": False}
        return {
            "tvh": tvh,
            "socket": sock,
            "channels_cached": len(db.get_tvh_channels()),
            "tags_cached": len(db.get_tvh_tags()),
            "grabbers_count": len(grabbers),
            "grabbers": grabbers,
            "coverage": coverage,
            "recent_runs": db.list_run_logs(10),
        }

    # --- TVH Cache ---
    @app.post("/api/tvh/sync")
    async def api_tvh_sync():
        try:
            return await asyncio.to_thread(orch.sync_tvh_cache)
        except Exception as e:
            raise HTTPException(status_code=502, detail=str(e))

    @app.get("/api/tvh/channels")
    async def api_tvh_channels():
        return {"channels": db.get_tvh_channels(), "tags": db.get_tvh_tags()}

    # --- Grabbers ---
    @app.get("/api/grabbers")
    async def api_list_grabbers():
        items = db.list_grabbers()
        for g in items:
            g["next_runs"] = next_cron_runs(g["cron"], 3)
        return {"grabbers": items}

    @app.post("/api/grabbers")
    async def api_create_grabber(body: GrabberIn):
        if body.kind not in ("url", "file", "pipe"):
            raise HTTPException(400, "kind must be url, file, or pipe")
        try:
            g = db.create_grabber(body.model_dump())
        except Exception as e:
            raise HTTPException(400, str(e))
        orch.reload_schedules()
        g["next_runs"] = next_cron_runs(g["cron"], 3)
        return g

    @app.put("/api/grabbers/{grabber_id}")
    async def api_update_grabber(grabber_id: int, body: GrabberIn):
        g = db.update_grabber(grabber_id, body.model_dump())
        if not g:
            raise HTTPException(404, "Grabber not found")
        orch.reload_schedules()
        g["next_runs"] = next_cron_runs(g["cron"], 3)
        return g

    @app.delete("/api/grabbers/{grabber_id}")
    async def api_delete_grabber(grabber_id: int):
        if not db.delete_grabber(grabber_id):
            raise HTTPException(404, "Grabber not found")
        orch.reload_schedules()
        return {"ok": True}

    @app.get("/api/cron/preview")
    async def api_cron_preview(expr: str):
        runs = next_cron_runs(expr, 3)
        return {"valid": len(runs) > 0, "next_runs": runs}

    @app.post("/api/grabbers/{grabber_id}/test")
    async def api_test_grabber(grabber_id: int):
        try:
            return await asyncio.to_thread(orch.test_fetch, grabber_id)
        except Exception as e:
            raise HTTPException(400, str(e))

    @app.post("/api/grabbers/{grabber_id}/run")
    async def api_run_grabber(grabber_id: int, dry_run: bool = False, background: bool = True):
        if not db.get_grabber(grabber_id):
            raise HTTPException(404, "Grabber not found")
        if background:
            t = threading.Thread(target=orch.run_grabber, args=(grabber_id, dry_run), daemon=True)
            t.start()
            return {"ok": True, "started": True}
        return await asyncio.to_thread(orch.run_grabber, grabber_id, dry_run)

    @app.get("/api/grabbers/{grabber_id}/stream")
    async def api_stream_logs(grabber_id: int, request: Request):
        q = orch.subscribe_logs(grabber_id)

        async def event_gen():
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        msg = await asyncio.wait_for(q.get(), timeout=15.0)
                        if msg == "__DONE__":
                            yield "event: done\ndata: finished\n\n"
                            break
                        yield f"data: {msg}\n\n"
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
            finally:
                orch.unsubscribe_logs(grabber_id, q)

        return StreamingResponse(event_gen(), media_type="text/event-stream")

    # --- Mapping ---
    @app.put("/api/grabbers/{grabber_id}/match-rule")
    async def api_update_match_rule(grabber_id: int, rule: MatchRuleIn):
        g = db.update_match_rule(grabber_id, rule.model_dump())
        if not g:
            raise HTTPException(404, "Grabber not found")
        return g

    @app.post("/api/grabbers/{grabber_id}/mapping/preview")
    async def api_preview_mapping(grabber_id: int, rule: Optional[MatchRuleIn] = None):
        try:
            return await asyncio.to_thread(
                orch.preview_mapping, grabber_id, rule.model_dump() if rule else None
            )
        except Exception as e:
            raise HTTPException(400, str(e))

    @app.get("/api/grabbers/{grabber_id}/mappings")
    async def api_get_mappings(grabber_id: int):
        return {
            "mappings": db.get_mappings(grabber_id),
            "overrides": db.get_overrides(grabber_id),
        }

    @app.post("/api/grabbers/{grabber_id}/override")
    async def api_set_override(grabber_id: int, body: OverrideIn):
        if body.tvh_uuid == "__CLEAR__":
            db.delete_override(grabber_id, body.xmltv_id)
        else:
            db.set_override(grabber_id, body.xmltv_id, body.tvh_uuid)
        return {"ok": True}

    # --- Post-Processor Pipeline ---
    @app.get("/api/postprocs")
    async def api_list_postprocs():
        builtin = []
        if os.path.isdir(SCRIPTS_DIR):
            for fn in sorted(os.listdir(SCRIPTS_DIR)):
                if fn.endswith(".py"):
                    builtin.append({"name": fn, "cmd": f"python3 {os.path.join(SCRIPTS_DIR, fn)}"})
        return {"postprocs": db.list_postprocs(None), "builtin_scripts": builtin}

    @app.post("/api/postprocs")
    async def api_create_postproc(body: PostProcIn):
        return db.create_postproc(body.model_dump())

    @app.put("/api/postprocs/{proc_id}")
    async def api_update_postproc(proc_id: int, body: PostProcIn):
        p = db.update_postproc(proc_id, body.model_dump())
        if not p:
            raise HTTPException(404, "Post-processor not found")
        return p

    @app.delete("/api/postprocs/{proc_id}")
    async def api_delete_postproc(proc_id: int):
        if not db.delete_postproc(proc_id):
            raise HTTPException(404, "Post-processor not found")
        return {"ok": True}

    @app.post("/api/postprocs/reorder")
    async def api_reorder_postprocs(body: ReorderIn):
        db.reorder_postprocs(body.ordered_ids)
        return {"ok": True}

    @app.post("/api/postprocs/{proc_id}/test")
    async def api_test_postproc(proc_id: int, body: StepTestIn):
        all_steps = db.list_postprocs(None)
        step = next((s for s in all_steps if s["id"] == proc_id), None)
        if not step:
            raise HTTPException(404, "Post-processor not found")
        return await asyncio.to_thread(test_step_sample, step, body.sample_xml.encode("utf-8"))

    # --- Direct JSON EPG Ingestion (Endpoint 4) ---
    def _verify_bearer(authorization: Optional[str] = Header(default=None)) -> Dict[str, Any]:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(401, "Missing Bearer token")
        raw = authorization.split(" ", 1)[1].strip()
        tok = db.verify_ingest_token(hash_token(raw))
        if not tok:
            raise HTTPException(403, "Invalid API token")
        return tok

    @app.post("/api/v1/epg")
    async def api_v1_epg_ingest(payload: JsonEpgPayload, tok: Dict[str, Any] = Depends(_verify_bearer)):
        return await asyncio.to_thread(ingest_json_epg, db, payload, tok["label"])

    @app.get("/api/ingest/tokens")
    async def api_list_tokens():
        return {"tokens": db.list_ingest_tokens(), "logs": db.list_json_ingest_logs(50)}

    @app.post("/api/ingest/tokens")
    async def api_create_token(body: TokenIn):
        raw, thash, prefix = generate_token()
        rec = db.create_ingest_token(thash, prefix, body.label)
        rec["token"] = raw  # Shown once!
        return rec

    @app.delete("/api/ingest/tokens/{key_id}")
    async def api_delete_token(key_id: int):
        if not db.delete_ingest_token(key_id):
            raise HTTPException(404, "Token not found")
        return {"ok": True}

    # --- Script Tasks ---
    @app.get("/api/tasks")
    async def api_list_tasks():
        items = db.list_tasks()
        for t in items:
            t["next_runs"] = next_cron_runs(t["cron"], 3) if (t["enabled"] and t.get("cron")) else []
        return {"tasks": items}

    @app.post("/api/tasks")
    async def api_create_task(body: ScriptTaskIn):
        try:
            t = db.create_task(body.model_dump())
        except Exception as e:
            raise HTTPException(400, str(e))
        t["next_runs"] = next_cron_runs(t["cron"], 3) if (t["enabled"] and t.get("cron")) else []
        return t

    @app.put("/api/tasks/{task_id}")
    async def api_update_task(task_id: int, body: ScriptTaskIn):
        t = db.update_task(task_id, body.model_dump())
        if not t:
            raise HTTPException(404, "Task not found")
        t["next_runs"] = next_cron_runs(t["cron"], 3) if (t["enabled"] and t.get("cron")) else []
        return t

    @app.delete("/api/tasks/{task_id}")
    async def api_delete_task(task_id: int):
        if not db.delete_task(task_id):
            raise HTTPException(404, "Task not found")
        return {"ok": True}

    @app.post("/api/tasks/{task_id}/run")
    async def api_run_task(task_id: int, background: bool = True):
        if not db.get_task(task_id):
            raise HTTPException(404, "Task not found")
        if background:
            threading.Thread(target=orch.run_task, args=(task_id,), daemon=True).start()
            return {"ok": True, "started": True}
        return await asyncio.to_thread(orch.run_task, task_id)

    @app.get("/api/tasks/{task_id}/stream")
    async def api_stream_task_logs(task_id: int, request: Request):
        q = orch.subscribe_task_logs(task_id)

        async def event_gen():
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        msg = await asyncio.wait_for(q.get(), timeout=15.0)
                        if msg == "__DONE__":
                            yield "event: done\ndata: finished\n\n"
                            break
                        yield f"data: {msg}\n\n"
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
            finally:
                orch.unsubscribe_task_logs(task_id, q)

        return StreamingResponse(event_gen(), media_type="text/event-stream")

    # --- Logs & Settings ---
    @app.get("/api/logs")
    async def api_logs(limit: int = 50):
        return {"runs": db.list_run_logs(limit)}

    def _masked_settings(raw: Dict[str, Any]) -> Dict[str, Any]:
        s = dict(raw)
        s["tvh_pass_set"] = bool(s.get("tvh_pass"))
        s["tvh_pass"] = ""
        return s

    @app.get("/api/settings")
    async def api_get_settings():
        return {"settings": _masked_settings(db.get_settings())}

    @app.put("/api/settings")
    async def api_put_settings(updates: Dict[str, Any]):
        clean = dict(updates)
        clean.pop("tvh_pass_set", None)
        if not clean.get("tvh_pass"):
            clean.pop("tvh_pass", None)
        return {"settings": _masked_settings(db.set_settings(clean))}

    return app


app = create_app()
