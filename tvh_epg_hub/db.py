from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

DEFAULT_DB_PATH = os.environ.get(
    "EPGHUB_DB_PATH",
    os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "epghub.db"),
)

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS grabber (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('url', 'file', 'pipe')),
    target TEXT NOT NULL,
    headers_json TEXT NOT NULL DEFAULT '{}',
    cron TEXT NOT NULL DEFAULT '0 */6 * * *',
    priority INTEGER NOT NULL DEFAULT 100,
    enabled INTEGER NOT NULL DEFAULT 1,
    timeout_s INTEGER NOT NULL DEFAULT 120,
    last_run TEXT,
    last_status TEXT,
    last_log TEXT
);

CREATE TABLE IF NOT EXISTS match_rule (
    grabber_id INTEGER PRIMARY KEY REFERENCES grabber(id) ON DELETE CASCADE,
    tag_uuids_json TEXT NOT NULL DEFAULT '[]',
    keys_json TEXT NOT NULL DEFAULT '["tvg_id", "number", "name"]',
    name_mode TEXT NOT NULL DEFAULT 'normalized' CHECK(name_mode IN ('exact', 'normalized', 'fuzzy')),
    fuzzy_threshold INTEGER NOT NULL DEFAULT 88,
    require_all INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS override (
    grabber_id INTEGER NOT NULL REFERENCES grabber(id) ON DELETE CASCADE,
    xmltv_id TEXT NOT NULL,
    tvh_uuid TEXT,
    PRIMARY KEY (grabber_id, xmltv_id)
);

CREATE TABLE IF NOT EXISTS mapping (
    grabber_id INTEGER NOT NULL REFERENCES grabber(id) ON DELETE CASCADE,
    xmltv_id TEXT NOT NULL,
    xmltv_name TEXT,
    tvh_uuid TEXT,
    tvh_name TEXT,
    method TEXT NOT NULL,
    score REAL NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (grabber_id, xmltv_id)
);

CREATE TABLE IF NOT EXISTS postproc (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    grabber_id INTEGER REFERENCES grabber(id) ON DELETE CASCADE,
    position INTEGER NOT NULL DEFAULT 0,
    name TEXT NOT NULL,
    cmd TEXT NOT NULL,
    io_format TEXT NOT NULL DEFAULT 'xmltv' CHECK(io_format IN ('xmltv', 'json')),
    timeout_s INTEGER NOT NULL DEFAULT 60,
    env_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 1,
    on_fail TEXT NOT NULL DEFAULT 'skip' CHECK(on_fail IN ('skip', 'abort'))
);

CREATE TABLE IF NOT EXISTS tvh_channel_cache (
    uuid TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    number REAL,
    tags_json TEXT NOT NULL DEFAULT '[]',
    tvg_id TEXT,
    icon TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tvh_tag_cache (
    uuid TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS run_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    grabber_id INTEGER REFERENCES grabber(id) ON DELETE SET NULL,
    grabber_name TEXT,
    started TEXT NOT NULL,
    finished TEXT,
    stage TEXT NOT NULL DEFAULT 'init',
    programmes_in INTEGER NOT NULL DEFAULT 0,
    programmes_out INTEGER NOT NULL DEFAULT 0,
    channels_matched INTEGER NOT NULL DEFAULT 0,
    unmatched INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'running',
    error TEXT,
    log_text TEXT
);

CREATE TABLE IF NOT EXISTS json_ingest_key (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_hash TEXT NOT NULL UNIQUE,
    token_prefix TEXT NOT NULL,
    label TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS json_ingest_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at TEXT NOT NULL,
    token_label TEXT,
    channels_count INTEGER NOT NULL DEFAULT 0,
    programmes_accepted INTEGER NOT NULL DEFAULT 0,
    rejected_json TEXT NOT NULL DEFAULT '[]',
    error TEXT
);

CREATE TABLE IF NOT EXISTS script_task (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    cmd TEXT NOT NULL,
    cron TEXT NOT NULL DEFAULT '0 * * * *',
    timeout_s INTEGER NOT NULL DEFAULT 300,
    env_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 1,
    last_run TEXT,
    last_status TEXT,
    last_duration_s REAL,
    last_log TEXT
);
"""

DEFAULT_SETTINGS = {
    "tvh_url": os.environ.get("TVH_URL", "http://127.0.0.1:9981"),
    "tvh_user": os.environ.get("TVH_USER", ""),
    "tvh_pass": os.environ.get("TVH_PASS", ""),
    "xmltv_sock": os.environ.get("TVH_XMLTV_SOCK", "/home/hts/.hts/tvheadend/epggrab/xmltv.sock"),
    "batch_size": "50",
    "enforce_tvh_bindings": "1",
    "trigger_tvh_rerun": "0",
}


class Database:
    def __init__(self, path: str = DEFAULT_DB_PATH):
        self.path = path
        self._lock = threading.RLock()
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def conn(self):
        with self._lock:
            c = self._connect()
            try:
                yield c
                c.commit()
            except Exception:
                c.rollback()
                raise
            finally:
                c.close()

    def _init_db(self):
        with self.conn() as c:
            c.executescript(SCHEMA_SQL)
            for k, v in DEFAULT_SETTINGS.items():
                c.execute("INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)", (k, v))

    # --- Settings ---
    def get_settings(self) -> Dict[str, str]:
        with self.conn() as c:
            rows = c.execute("SELECT key, value FROM settings").fetchall()
            return {r["key"]: r["value"] for r in rows}

    def set_settings(self, updates: Dict[str, Any]) -> Dict[str, str]:
        with self.conn() as c:
            for k, v in updates.items():
                c.execute(
                    "INSERT INTO settings(key, value) VALUES(?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (k, str(v)),
                )
        return self.get_settings()

    # --- Grabbers ---
    def list_grabbers(self) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                """
                SELECT g.*, m.tag_uuids_json, m.keys_json, m.name_mode, m.fuzzy_threshold, m.require_all
                FROM grabber g
                LEFT JOIN match_rule m ON m.grabber_id = g.id
                ORDER BY g.priority ASC, g.id ASC
                """
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["headers"] = json.loads(d.pop("headers_json") or "{}")
                d["match_rule"] = {
                    "tag_uuids": json.loads(d.pop("tag_uuids_json") or "[]"),
                    "keys": json.loads(d.pop("keys_json") or '["tvg_id","number","name"]'),
                    "name_mode": d.pop("name_mode") or "normalized",
                    "fuzzy_threshold": d.pop("fuzzy_threshold") if d.get("fuzzy_threshold") is not None else 88,
                    "require_all": bool(d.pop("require_all") or 0),
                }
                d["enabled"] = bool(d["enabled"])
                out.append(d)
            return out

    def get_grabber(self, grabber_id: int) -> Optional[Dict[str, Any]]:
        for g in self.list_grabbers():
            if g["id"] == grabber_id:
                return g
        return None

    def create_grabber(self, data: Dict[str, Any]) -> Dict[str, Any]:
        with self.conn() as c:
            cur = c.execute(
                """
                INSERT INTO grabber(name, kind, target, headers_json, cron, priority, enabled, timeout_s)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data["name"],
                    data["kind"],
                    data["target"],
                    json.dumps(data.get("headers") or {}),
                    data.get("cron", "0 */6 * * *"),
                    int(data.get("priority", 100)),
                    1 if data.get("enabled", True) else 0,
                    int(data.get("timeout_s", 120)),
                ),
            )
            gid = cur.lastrowid
            mr = data.get("match_rule") or {}
            c.execute(
                """
                INSERT INTO match_rule(grabber_id, tag_uuids_json, keys_json, name_mode, fuzzy_threshold, require_all)
                VALUES(?, ?, ?, ?, ?, ?)
                """,
                (
                    gid,
                    json.dumps(mr.get("tag_uuids", [])),
                    json.dumps(mr.get("keys", ["tvg_id", "number", "name"])),
                    mr.get("name_mode", "normalized"),
                    int(mr.get("fuzzy_threshold", 88)),
                    1 if mr.get("require_all", False) else 0,
                ),
            )
        return self.get_grabber(gid)

    def update_grabber(self, grabber_id: int, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        with self.conn() as c:
            existing = c.execute("SELECT id FROM grabber WHERE id=?", (grabber_id,)).fetchone()
            if not existing:
                return None
            fields = []
            vals = []
            for col, key in [
                ("name", "name"),
                ("kind", "kind"),
                ("target", "target"),
                ("cron", "cron"),
                ("priority", "priority"),
                ("timeout_s", "timeout_s"),
            ]:
                if key in data and data[key] is not None:
                    fields.append(f"{col}=?")
                    vals.append(data[key])
            if "headers" in data and data["headers"] is not None:
                fields.append("headers_json=?")
                vals.append(json.dumps(data["headers"]))
            if "enabled" in data and data["enabled"] is not None:
                fields.append("enabled=?")
                vals.append(1 if data["enabled"] else 0)
            if fields:
                vals.append(grabber_id)
                c.execute(f"UPDATE grabber SET {', '.join(fields)} WHERE id=?", vals)
            if "match_rule" in data and data["match_rule"] is not None:
                self._upsert_match_rule(c, grabber_id, data["match_rule"])
        return self.get_grabber(grabber_id)

    def _upsert_match_rule(self, c: sqlite3.Connection, grabber_id: int, mr: Dict[str, Any]):
        c.execute(
            """
            INSERT INTO match_rule(grabber_id, tag_uuids_json, keys_json, name_mode, fuzzy_threshold, require_all)
            VALUES(?, ?, ?, ?, ?, ?)
            ON CONFLICT(grabber_id) DO UPDATE SET
                tag_uuids_json=excluded.tag_uuids_json,
                keys_json=excluded.keys_json,
                name_mode=excluded.name_mode,
                fuzzy_threshold=excluded.fuzzy_threshold,
                require_all=excluded.require_all
            """,
            (
                grabber_id,
                json.dumps(mr.get("tag_uuids", [])),
                json.dumps(mr.get("keys", ["tvg_id", "number", "name"])),
                mr.get("name_mode", "normalized"),
                int(mr.get("fuzzy_threshold", 88)),
                1 if mr.get("require_all", False) else 0,
            ),
        )

    def update_match_rule(self, grabber_id: int, mr: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        with self.conn() as c:
            if not c.execute("SELECT id FROM grabber WHERE id=?", (grabber_id,)).fetchone():
                return None
            self._upsert_match_rule(c, grabber_id, mr)
        return self.get_grabber(grabber_id)

    def delete_grabber(self, grabber_id: int) -> bool:
        with self.conn() as c:
            cur = c.execute("DELETE FROM grabber WHERE id=?", (grabber_id,))
            return cur.rowcount > 0

    def update_grabber_run_state(self, grabber_id: int, status: str, log_text: str):
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            c.execute(
                "UPDATE grabber SET last_run=?, last_status=?, last_log=? WHERE id=?",
                (now, status, log_text[-8000:], grabber_id),
            )

    # --- Overrides & Mappings ---
    def get_overrides(self, grabber_id: int) -> Dict[str, Optional[str]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT xmltv_id, tvh_uuid FROM override WHERE grabber_id=?", (grabber_id,)
            ).fetchall()
            return {r["xmltv_id"]: r["tvh_uuid"] for r in rows}

    def set_override(self, grabber_id: int, xmltv_id: str, tvh_uuid: Optional[str]):
        with self.conn() as c:
            c.execute(
                """
                INSERT INTO override(grabber_id, xmltv_id, tvh_uuid)
                VALUES(?, ?, ?)
                ON CONFLICT(grabber_id, xmltv_id) DO UPDATE SET tvh_uuid=excluded.tvh_uuid
                """,
                (grabber_id, xmltv_id, tvh_uuid),
            )

    def delete_override(self, grabber_id: int, xmltv_id: str):
        with self.conn() as c:
            c.execute(
                "DELETE FROM override WHERE grabber_id=? AND xmltv_id=?",
                (grabber_id, xmltv_id),
            )

    def save_mappings(self, grabber_id: int, rows: List[Dict[str, Any]]):
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            c.execute("DELETE FROM mapping WHERE grabber_id=?", (grabber_id,))
            c.executemany(
                """
                INSERT INTO mapping(grabber_id, xmltv_id, xmltv_name, tvh_uuid, tvh_name, method, score, status, updated_at)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        grabber_id,
                        r["xmltv_id"],
                        r.get("xmltv_name", ""),
                        r.get("tvh_uuid"),
                        r.get("tvh_name"),
                        r.get("method", "none"),
                        float(r.get("score", 0)),
                        r.get("status", "unmatched"),
                        now,
                    )
                    for r in rows
                ],
            )

    def get_mappings(self, grabber_id: int) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT * FROM mapping WHERE grabber_id=? ORDER BY status, xmltv_id", (grabber_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    # --- Post-processors ---
    def list_postprocs(self, grabber_id: Optional[int] = None, include_global: bool = True) -> List[Dict[str, Any]]:
        with self.conn() as c:
            if grabber_id is None:
                rows = c.execute("SELECT * FROM postproc ORDER BY grabber_id IS NOT NULL, position ASC, id ASC").fetchall()
            elif include_global:
                rows = c.execute(
                    "SELECT * FROM postproc WHERE grabber_id IS NULL OR grabber_id=? "
                    "ORDER BY (grabber_id IS NOT NULL) ASC, position ASC, id ASC",
                    (grabber_id,),
                ).fetchall()
            else:
                rows = c.execute(
                    "SELECT * FROM postproc WHERE grabber_id=? ORDER BY position ASC, id ASC",
                    (grabber_id,),
                ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["env"] = json.loads(d.pop("env_json") or "{}")
                d["enabled"] = bool(d["enabled"])
                out.append(d)
            return out

    def create_postproc(self, data: Dict[str, Any]) -> Dict[str, Any]:
        with self.conn() as c:
            cur = c.execute(
                """
                INSERT INTO postproc(grabber_id, position, name, cmd, io_format, timeout_s, env_json, enabled, on_fail)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data.get("grabber_id"),
                    int(data.get("position", 0)),
                    data["name"],
                    data["cmd"],
                    data.get("io_format", "xmltv"),
                    int(data.get("timeout_s", 60)),
                    json.dumps(data.get("env") or {}),
                    1 if data.get("enabled", True) else 0,
                    data.get("on_fail", "skip"),
                ),
            )
            pid = cur.lastrowid
            row = c.execute("SELECT * FROM postproc WHERE id=?", (pid,)).fetchone()
            d = dict(row)
            d["env"] = json.loads(d.pop("env_json") or "{}")
            d["enabled"] = bool(d["enabled"])
            return d

    def update_postproc(self, proc_id: int, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        with self.conn() as c:
            if not c.execute("SELECT id FROM postproc WHERE id=?", (proc_id,)).fetchone():
                return None
            fields, vals = [], []
            for col in ("grabber_id", "position", "name", "cmd", "io_format", "timeout_s", "on_fail"):
                if col in data:
                    fields.append(f"{col}=?")
                    vals.append(data[col])
            if "env" in data and data["env"] is not None:
                fields.append("env_json=?")
                vals.append(json.dumps(data["env"]))
            if "enabled" in data and data["enabled"] is not None:
                fields.append("enabled=?")
                vals.append(1 if data["enabled"] else 0)
            if fields:
                vals.append(proc_id)
                c.execute(f"UPDATE postproc SET {', '.join(fields)} WHERE id=?", vals)
            row = c.execute("SELECT * FROM postproc WHERE id=?", (proc_id,)).fetchone()
            d = dict(row)
            d["env"] = json.loads(d.pop("env_json") or "{}")
            d["enabled"] = bool(d["enabled"])
            return d

    def delete_postproc(self, proc_id: int) -> bool:
        with self.conn() as c:
            return c.execute("DELETE FROM postproc WHERE id=?", (proc_id,)).rowcount > 0

    def reorder_postprocs(self, ordered_ids: List[int]):
        with self.conn() as c:
            for idx, pid in enumerate(ordered_ids):
                c.execute("UPDATE postproc SET position=? WHERE id=?", (idx, pid))

    # --- TVH Cache ---
    def save_tvh_cache(self, channels: List[Dict[str, Any]], tags: List[Dict[str, Any]]):
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            c.execute("DELETE FROM tvh_channel_cache")
            c.executemany(
                """
                INSERT INTO tvh_channel_cache(uuid, name, number, tags_json, tvg_id, icon, enabled, fetched_at)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        ch["uuid"],
                        ch.get("name", ""),
                        ch.get("number"),
                        json.dumps(ch.get("tags", [])),
                        ch.get("tvg_id"),
                        ch.get("icon"),
                        1 if ch.get("enabled", True) else 0,
                        now,
                    )
                    for ch in channels
                ],
            )
            c.execute("DELETE FROM tvh_tag_cache")
            c.executemany(
                "INSERT INTO tvh_tag_cache(uuid, name, fetched_at) VALUES(?, ?, ?)",
                [(t["uuid"], t.get("name", ""), now) for t in tags],
            )

    def get_tvh_channels(self) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM tvh_channel_cache ORDER BY number ASC, name ASC").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["tags"] = json.loads(d.pop("tags_json") or "[]")
                d["enabled"] = bool(d["enabled"])
                out.append(d)
            return out

    def get_tvh_tags(self) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM tvh_tag_cache ORDER BY name ASC").fetchall()
            return [dict(r) for r in rows]

    # --- Run logs ---
    def create_run_log(self, grabber_id: Optional[int], grabber_name: str) -> int:
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            cur = c.execute(
                "INSERT INTO run_log(grabber_id, grabber_name, started, stage, status) VALUES(?, ?, ?, 'fetch', 'running')",
                (grabber_id, grabber_name, now),
            )
            return cur.lastrowid

    def finish_run_log(
        self,
        run_id: int,
        stage: str,
        status: str,
        programmes_in: int = 0,
        programmes_out: int = 0,
        channels_matched: int = 0,
        unmatched: int = 0,
        error: Optional[str] = None,
        log_text: str = "",
    ):
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            c.execute(
                """
                UPDATE run_log
                SET finished=?, stage=?, status=?, programmes_in=?, programmes_out=?,
                    channels_matched=?, unmatched=?, error=?, log_text=?
                WHERE id=?
                """,
                (now, stage, status, programmes_in, programmes_out, channels_matched, unmatched, error, log_text[-16000:], run_id),
            )

    def list_run_logs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM run_log ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
            return [dict(r) for r in rows]

    # --- JSON Ingest Tokens & Logs ---
    def create_ingest_token(self, token_hash: str, token_prefix: str, label: str) -> Dict[str, Any]:
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            cur = c.execute(
                "INSERT INTO json_ingest_key(token_hash, token_prefix, label, created_at) VALUES(?, ?, ?, ?)",
                (token_hash, token_prefix, label, now),
            )
            return {"id": cur.lastrowid, "token_prefix": token_prefix, "label": label, "created_at": now}

    def list_ingest_tokens(self) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT id, token_prefix, label, created_at FROM json_ingest_key ORDER BY id DESC").fetchall()
            return [dict(r) for r in rows]

    def verify_ingest_token(self, token_hash: str) -> Optional[Dict[str, Any]]:
        with self.conn() as c:
            row = c.execute(
                "SELECT id, token_prefix, label, created_at FROM json_ingest_key WHERE token_hash=?",
                (token_hash,),
            ).fetchone()
            return dict(row) if row else None

    def delete_ingest_token(self, key_id: int) -> bool:
        with self.conn() as c:
            return c.execute("DELETE FROM json_ingest_key WHERE id=?", (key_id,)).rowcount > 0

    def log_json_ingest(
        self,
        token_label: str,
        channels_count: int,
        programmes_accepted: int,
        rejected: List[Dict[str, Any]],
        error: Optional[str] = None,
    ):
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            c.execute(
                """
                INSERT INTO json_ingest_log(received_at, token_label, channels_count, programmes_accepted, rejected_json, error)
                VALUES(?, ?, ?, ?, ?, ?)
                """,
                (now, token_label, channels_count, programmes_accepted, json.dumps(rejected), error),
            )

    def list_json_ingest_logs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM json_ingest_log ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["rejected"] = json.loads(d.pop("rejected_json") or "[]")
                out.append(d)
            return out

    # --- Script Tasks ---
    def list_tasks(self) -> List[Dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM script_task ORDER BY id ASC").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["env"] = json.loads(d.pop("env_json") or "{}")
                d["enabled"] = bool(d["enabled"])
                out.append(d)
            return out

    def get_task(self, task_id: int) -> Optional[Dict[str, Any]]:
        for t in self.list_tasks():
            if t["id"] == task_id:
                return t
        return None

    def create_task(self, data: Dict[str, Any]) -> Dict[str, Any]:
        with self.conn() as c:
            cur = c.execute(
                """
                INSERT INTO script_task(name, cmd, cron, timeout_s, env_json, enabled)
                VALUES(?, ?, ?, ?, ?, ?)
                """,
                (
                    data["name"],
                    data["cmd"],
                    data.get("cron", ""),
                    int(data.get("timeout_s", 300)),
                    json.dumps(data.get("env") or {}),
                    1 if data.get("enabled", True) else 0,
                ),
            )
            tid = cur.lastrowid
        return self.get_task(tid)

    def update_task(self, task_id: int, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        with self.conn() as c:
            if not c.execute("SELECT id FROM script_task WHERE id=?", (task_id,)).fetchone():
                return None
            fields, vals = [], []
            for col in ("name", "cmd", "cron", "timeout_s"):
                if col in data and data[col] is not None:
                    fields.append(f"{col}=?")
                    vals.append(data[col])
            if "env" in data and data["env"] is not None:
                fields.append("env_json=?")
                vals.append(json.dumps(data["env"]))
            if "enabled" in data and data["enabled"] is not None:
                fields.append("enabled=?")
                vals.append(1 if data["enabled"] else 0)
            if fields:
                vals.append(task_id)
                c.execute(f"UPDATE script_task SET {', '.join(fields)} WHERE id=?", vals)
        return self.get_task(task_id)

    def delete_task(self, task_id: int) -> bool:
        with self.conn() as c:
            return c.execute("DELETE FROM script_task WHERE id=?", (task_id,)).rowcount > 0

    def update_task_run_state(self, task_id: int, status: str, duration_s: float, log_text: str):
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn() as c:
            c.execute(
                "UPDATE script_task SET last_run=?, last_status=?, last_duration_s=?, last_log=? WHERE id=?",
                (now, status, round(duration_s, 2), log_text[-16000:], task_id),
            )
