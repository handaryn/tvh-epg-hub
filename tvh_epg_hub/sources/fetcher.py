from __future__ import annotations

import gzip
import io
import lzma
import os
import shlex
import subprocess
import zipfile
from dataclasses import dataclass
from typing import Dict, Optional

import httpx


@dataclass
class FetchResult:
    raw_bytes: bytes
    compression: str  # none | gzip | zip | xz
    source_bytes: int
    info: str = ""


def decompress_bytes(data: bytes) -> tuple[bytes, str]:
    """Detect compression via magic bytes and decompress cleanly."""
    if not data:
        return b"", "none"
    # GZIP: 1f 8b
    if data[:2] == b"\x1f\x8b":
        return gzip.decompress(data), "gzip"
    # XZ: fd 37 7a 58 5a 00
    if data[:6] == b"\xfd7zXZ\x00":
        return lzma.decompress(data), "xz"
    # ZIP: PK\x03\x04
    if data[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            names = [n for n in zf.namelist() if not n.endswith("/")]
            xml_names = [n for n in names if n.lower().endswith((".xml", ".xmltv"))]
            pick = xml_names[0] if xml_names else (names[0] if names else None)
            if not pick:
                raise ValueError("ZIP archive contains no files")
            inner = zf.read(pick)
            # Handle gzip-inside-zip if encountered
            if inner[:2] == b"\x1f\x8b":
                return gzip.decompress(inner), "zip+gzip"
            return inner, "zip"
    return data, "none"


def fetch_source(
    kind: str,
    target: str,
    headers: Optional[Dict[str, str]] = None,
    timeout_s: int = 120,
) -> FetchResult:
    kind = kind.lower().strip()
    if kind == "url":
        hdrs = {"User-Agent": "TVH-EPG-Hub/1.0"}
        if headers:
            hdrs.update(headers)
        with httpx.Client(follow_redirects=True, timeout=timeout_s) as client:
            resp = client.get(target, headers=hdrs)
            resp.raise_for_status()
            raw = resp.content
        decoded, comp = decompress_bytes(raw)
        return FetchResult(
            raw_bytes=decoded,
            compression=comp,
            source_bytes=len(raw),
            info=f"HTTP {resp.status_code} ({len(raw)} B -> {len(decoded)} B, {comp})",
        )

    elif kind == "file":
        path = target[7:] if target.startswith("file://") else target
        path = os.path.expanduser(path)
        if not os.path.isfile(path):
            raise FileNotFoundError(f"File not found: {path}")
        with open(path, "rb") as f:
            raw = f.read()
        decoded, comp = decompress_bytes(raw)
        return FetchResult(
            raw_bytes=decoded,
            compression=comp,
            source_bytes=len(raw),
            info=f"File {path} ({len(raw)} B -> {len(decoded)} B, {comp})",
        )

    elif kind == "pipe":
        cmd = target[7:] if target.startswith("pipe://") else target
        proc = subprocess.run(
            cmd,
            shell=True,
            capture_output=True,
            timeout=timeout_s,
        )
        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"Pipe command exited {proc.returncode}: {err[:500]}")
        raw = proc.stdout
        decoded, comp = decompress_bytes(raw)
        return FetchResult(
            raw_bytes=decoded,
            compression=comp,
            source_bytes=len(raw),
            info=f"Pipe `{cmd}` ({len(raw)} B -> {len(decoded)} B, {comp})",
        )

    else:
        raise ValueError(f"Unsupported grabber kind: {kind}")


def fetch_channels_header(
    kind: str,
    target: str,
    headers: Optional[Dict[str, str]] = None,
    timeout_s: int = 60,
    max_header_bytes: int = 8 * 1024 * 1024,
) -> bytes:
    """
    Fast fetch for Mapping Preview: for uncompressed XMLTV URLs/files, streams chunks and
    stops as soon as `<programme` appears (usually <500 KB instead of 400+ MB!).
    Falls back to full fetch_source() if compressed or if pipe://.
    """
    kind = kind.lower().strip()
    if kind == "url":
        hdrs = {"User-Agent": "TVH-EPG-Hub/1.0"}
        if headers:
            hdrs.update(headers)
        buf = bytearray()
        with httpx.Client(follow_redirects=True, timeout=timeout_s) as client:
            with client.stream("GET", target, headers=hdrs) as resp:
                resp.raise_for_status()
                for chunk in resp.iter_bytes(chunk_size=65536):
                    if not chunk:
                        continue
                    buf.extend(chunk)
                    # If compressed (gz/zip/xz), fall back to full fetch
                    if len(buf) >= 6 and (
                        buf[:2] == b"\x1f\x8b" or buf[:4] == b"PK\x03\x04" or buf[:6] == b"\xfd7zXZ\x00"
                    ):
                        break
                    idx = buf.find(b"<programme")
                    if idx != -1:
                        return bytes(buf[:idx]) + b"</tv>"
                    if len(buf) >= max_header_bytes:
                        break
        # Compressed or no <programme seen within cap -> full fetch
        return fetch_source(kind, target, headers=headers, timeout_s=timeout_s).raw_bytes

    if kind == "file":
        path = target[7:] if target.startswith("file://") else target
        path = os.path.expanduser(path)
        if not os.path.isfile(path):
            raise FileNotFoundError(f"File not found: {path}")
        with open(path, "rb") as f:
            head = f.read(6)
            if head[:2] == b"\x1f\x8b" or head[:4] == b"PK\x03\x04" or head[:6] == b"\xfd7zXZ\x00":
                return fetch_source(kind, target, headers=headers, timeout_s=timeout_s).raw_bytes
            buf = bytearray(head)
            while len(buf) < max_header_bytes:
                chunk = f.read(65536)
                if not chunk:
                    return bytes(buf)
                buf.extend(chunk)
                idx = buf.find(b"<programme")
                if idx != -1:
                    return bytes(buf[:idx]) + b"</tv>"
        return fetch_source(kind, target, headers=headers, timeout_s=timeout_s).raw_bytes

    return fetch_source(kind, target, headers=headers, timeout_s=timeout_s).raw_bytes
