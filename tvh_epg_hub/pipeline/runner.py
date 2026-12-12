from __future__ import annotations

import difflib
import json
import os
import subprocess
import tempfile
from typing import Any, Callable, Dict, List, Optional, Tuple

from ..models import XmltvDocument
from ..xmltv.codec import doc_from_json_dict, doc_to_json_dict, parse_xmltv, write_xmltv


class PipelineAbortError(RuntimeError):
    pass


def _validate_integrity(before: XmltvDocument, after: XmltvDocument) -> Optional[str]:
    """Ensure a post-processor preserves channel IDs and doesn't explode programme count (>10%)."""
    before_ids = set(before.channels.keys())
    after_ids = set(after.channels.keys())
    missing = before_ids - after_ids
    if missing and len(after_ids) == 0 and len(before_ids) > 0:
        return "Output dropped all channels"
    b_cnt = len(before.programmes)
    a_cnt = len(after.programmes)
    if b_cnt > 0 and a_cnt > int(b_cnt * 1.10) + 10:
        return f"Programme count grew excessively ({b_cnt} -> {a_cnt}, >10%)"
    return None


def run_single_step(
    doc: XmltvDocument,
    step: Dict[str, Any],
    grabber_name: str = "manual",
    stage_index: int = 0,
    cache_dir: Optional[str] = None,
) -> Tuple[XmltvDocument, str, Optional[str]]:
    """
    Execute one post-processor step on an XmltvDocument.
    Returns (new_doc, stderr_log, error_or_None).
    """
    io_format = (step.get("io_format") or "xmltv").lower()
    cmd = step["cmd"]
    timeout_s = int(step.get("timeout_s") or 60)

    if io_format == "json":
        payload = json.dumps(doc_to_json_dict(doc), ensure_ascii=False).encode("utf-8")
    else:
        payload = write_xmltv(doc)

    env = os.environ.copy()
    env.update({str(k): str(v) for k, v in (step.get("env") or {}).items()})
    env["EPGHUB_FORMAT"] = io_format
    env["EPGHUB_GRABBER"] = grabber_name
    env["EPGHUB_STAGE_INDEX"] = str(stage_index)
    env["EPGHUB_CACHE_DIR"] = cache_dir or os.path.join(tempfile.gettempdir(), "tvh_epg_hub_cache")
    os.makedirs(env["EPGHUB_CACHE_DIR"], exist_ok=True)

    try:
        proc = subprocess.run(
            cmd,
            shell=True,
            input=payload,
            capture_output=True,
            timeout=timeout_s,
            env=env,
        )
    except subprocess.TimeoutExpired:
        return doc, "", f"Step '{step['name']}' timed out after {timeout_s}s"
    except Exception as e:
        return doc, "", f"Step '{step['name']}' failed to start: {e}"

    stderr_text = proc.stderr.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        return doc, stderr_text, f"Step '{step['name']}' exited {proc.returncode}: {stderr_text[:300]}"

    if not proc.stdout.strip():
        return doc, stderr_text, f"Step '{step['name']}' produced empty stdout"

    try:
        if io_format == "json":
            parsed = json.loads(proc.stdout.decode("utf-8"))
            new_doc = doc_from_json_dict(parsed)
        else:
            new_doc = parse_xmltv(proc.stdout)
    except Exception as e:
        return doc, stderr_text, f"Step '{step['name']}' returned unparseable {io_format}: {e}"

    err = _validate_integrity(doc, new_doc)
    if err:
        return doc, stderr_text, f"Step '{step['name']}' failed integrity check: {err}"

    return new_doc, stderr_text, None


def run_pipeline(
    doc: XmltvDocument,
    steps: List[Dict[str, Any]],
    grabber_name: str,
    log_cb: Optional[Callable[[str], None]] = None,
) -> XmltvDocument:
    """Run all enabled post-processor steps in order."""
    current = doc
    enabled_steps = [s for s in steps if s.get("enabled", True)]
    for idx, step in enumerate(enabled_steps):
        if log_cb:
            log_cb(f"[postproc {idx + 1}/{len(enabled_steps)}] Running '{step['name']}' ({step.get('io_format', 'xmltv')})...")
        new_doc, stderr_txt, err = run_single_step(current, step, grabber_name=grabber_name, stage_index=idx)
        if stderr_txt and log_cb:
            for line in stderr_txt.splitlines()[:15]:
                log_cb(f"  | {line}")
        if err:
            if (step.get("on_fail") or "skip") == "abort":
                if log_cb:
                    log_cb(f"  ! ABORT: {err}")
                raise PipelineAbortError(err)
            if log_cb:
                log_cb(f"  ! SKIP (keeping previous payload): {err}")
        else:
            current = new_doc
            if log_cb:
                log_cb(f"  ✓ OK ({len(current.channels)} ch, {len(current.programmes)} progs)")
    return current


def test_step_sample(step: Dict[str, Any], sample_xml: bytes) -> Dict[str, Any]:
    """Run a single post-processor on a sample XMLTV payload and return before/after unified diff."""
    before_doc = parse_xmltv(sample_xml)
    before_text = (
        json.dumps(doc_to_json_dict(before_doc), indent=2, ensure_ascii=False)
        if step.get("io_format") == "json"
        else write_xmltv(before_doc).decode("utf-8", errors="replace")
    )
    after_doc, stderr_txt, err = run_single_step(before_doc, step, grabber_name="sample-test", stage_index=0)
    after_text = (
        json.dumps(doc_to_json_dict(after_doc), indent=2, ensure_ascii=False)
        if step.get("io_format") == "json"
        else write_xmltv(after_doc).decode("utf-8", errors="replace")
    )
    diff_lines = list(
        difflib.unified_diff(
            before_text.splitlines(),
            after_text.splitlines(),
            fromfile="before",
            tofile="after",
            lineterm="",
        )
    )
    return {
        "ok": err is None,
        "error": err,
        "stderr": stderr_txt,
        "diff": "\n".join(diff_lines[:300]),
        "after_preview": after_text[:4000],
    }
