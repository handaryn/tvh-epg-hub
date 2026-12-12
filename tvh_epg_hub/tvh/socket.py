from __future__ import annotations

import os
import socket
import stat
from typing import Dict, Iterable, Tuple


def socket_status(sock_path: str) -> Dict[str, object]:
    if not sock_path:
        return {"exists": False, "writable": False, "path": sock_path, "error": "No socket path configured"}
    if not os.path.exists(sock_path):
        return {"exists": False, "writable": False, "path": sock_path, "error": "Socket path does not exist"}
    try:
        st = os.stat(sock_path)
        is_sock = stat.S_ISSOCK(st.st_mode)
        writable = os.access(sock_path, os.W_OK)
        return {"exists": True, "is_socket": is_sock, "writable": writable, "path": sock_path}
    except OSError as e:
        return {"exists": False, "writable": False, "path": sock_path, "error": str(e)}


def push_xmltv_socket(sock_path: str, payload: bytes, timeout_s: float = 30.0) -> int:
    """Stream raw XMLTV bytes into Tvheadend's UNIX domain xmltv.sock."""
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(timeout_s)
    try:
        s.connect(sock_path)
        view = memoryview(payload)
        total = 0
        chunk_size = 262144
        while total < len(payload):
            end = min(total + chunk_size, len(payload))
            s.sendall(view[total:end])
            total = end
        return total
    finally:
        s.close()


def push_xmltv_batches(sock_path: str, batches: Iterable[bytes], timeout_s: float = 30.0) -> Tuple[int, int]:
    """Push multiple XMLTV payloads sequentially. Returns (batch_count, total_bytes)."""
    count = 0
    total_bytes = 0
    for payload in batches:
        if not payload:
            continue
        total_bytes += push_xmltv_socket(sock_path, payload, timeout_s=timeout_s)
        count += 1
    return count, total_bytes
