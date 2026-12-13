import gzip
import io
import json
import lzma
import os
import socket
import tempfile
import threading
import unittest
import zipfile

from fastapi.testclient import TestClient

from tvh_epg_hub.app import create_app
from tvh_epg_hub.matching.engine import resolve_mappings
from tvh_epg_hub.models import XmltvChannel
from tvh_epg_hub.sources.fetcher import decompress_bytes, fetch_source
from tvh_epg_hub.xmltv.codec import parse_xmltv

SAMPLE_XMLTV = b"""<?xml version="1.0" encoding="UTF-8"?>
<tv>
  <channel id="disc.uk">
    <display-name>Discovery Channel HD</display-name>
    <lcn>125</lcn>
  </channel>
  <channel id="bbc1.uk">
    <display-name>BBC One</display-name>
    <lcn>101</lcn>
  </channel>
  <programme channel="disc.uk" start="20261212200000 +0000" stop="20261212210000 +0000">
    <title lang="en">Gold Rush</title>
    <desc lang="en">S04E13 Mining team hits bedrock in the Yukon.</desc>
    <category>Documentary</category>
  </programme>
  <programme channel="bbc1.uk" start="20261212220000 +0000" stop="20261212230000 +0000">
    <title lang="en">Match of the Day</title>
    <desc lang="en">Premier League highlights.</desc>
    <category>Soccer</category>
  </programme>
</tv>
"""


class TestTvhEpgHub(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.app = create_app(db_path=self.db_path)
        self.client = TestClient(self.app)
        self.scripts_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "scripts"))

    def tearDown(self):
        self.tmp.cleanup()

    def test_decompression_magic_bytes(self):
        # GZIP
        gz = gzip.compress(SAMPLE_XMLTV)
        out, comp = decompress_bytes(gz)
        self.assertEqual(comp, "gzip")
        self.assertEqual(out, SAMPLE_XMLTV)

        # XZ
        xz = lzma.compress(SAMPLE_XMLTV)
        out, comp = decompress_bytes(xz)
        self.assertEqual(comp, "xz")
        self.assertEqual(out, SAMPLE_XMLTV)

        # ZIP
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("guide.xml", SAMPLE_XMLTV)
        out, comp = decompress_bytes(buf.getvalue())
        self.assertEqual(comp, "zip")
        self.assertEqual(out, SAMPLE_XMLTV)

    def test_file_and_pipe_sources(self):
        gz_path = os.path.join(self.tmp.name, "epg.xml.gz")
        with open(gz_path, "wb") as f:
            f.write(gzip.compress(SAMPLE_XMLTV))
        res = fetch_source("file", f"file://{gz_path}")
        self.assertEqual(res.compression, "gzip")
        doc = parse_xmltv(res.raw_bytes)
        self.assertEqual(len(doc.channels), 2)
        self.assertEqual(len(doc.programmes), 2)

        pipe_res = fetch_source("pipe", f"pipe://cat {gz_path}")
        self.assertEqual(pipe_res.compression, "gzip")
        self.assertEqual(pipe_res.raw_bytes, SAMPLE_XMLTV)

    def test_tag_scoped_matching_prevents_discovery_collision(self):
        # Two "Discovery Channel" channels: one Satellite, one IPTV
        tvh_channels = [
            {"uuid": "uuid-sat-disc", "name": "Discovery Channel HD", "number": 520, "tags": ["tag-sat"], "tvg_id": None},
            {"uuid": "uuid-iptv-disc", "name": "UK: Discovery Channel FHD", "number": 125, "tags": ["tag-iptv"], "tvg_id": None},
            {"uuid": "uuid-iptv-bbc1", "name": "BBC One HD", "number": 101, "tags": ["tag-iptv"], "tvg_id": "bbc1.uk"},
        ]
        xmltv_channels = {
            "disc.uk": XmltvChannel(id="disc.uk", display_names=["Discovery Channel"], lcn="125"),
            "bbc1.uk": XmltvChannel(id="bbc1.uk", display_names=["BBC One"], lcn="101"),
        }

        # Unscoped by name with allow_variants=False -> ambiguous for Discovery (never guesses!)
        unscoped = resolve_mappings(
            xmltv_channels,
            tvh_channels,
            {"tag_uuids": [], "keys": ["name"], "name_mode": "normalized", "fuzzy_threshold": 88, "require_all": False, "allow_variants": False},
            {},
        )
        disc_row = next(r for r in unscoped if r["xmltv_id"] == "disc.uk")
        self.assertEqual(disc_row["status"], "ambiguous")
        self.assertIsNone(disc_row["tvh_uuid"])

        # Scoped to tag-iptv -> cleanly matches uuid-iptv-disc (and never touches tag-sat)!
        scoped = resolve_mappings(
            xmltv_channels,
            tvh_channels,
            {"tag_uuids": ["tag-iptv"], "keys": ["tvg_id", "number", "name"], "name_mode": "normalized", "fuzzy_threshold": 88, "require_all": False},
            {},
        )
        disc_row2 = next(r for r in scoped if r["xmltv_id"] == "disc.uk")
        self.assertEqual(disc_row2["status"], "matched")
        self.assertEqual(disc_row2["tvh_uuids"], ["uuid-iptv-disc"])

        # Manual override to ignore
        ignored = resolve_mappings(
            xmltv_channels,
            tvh_channels,
            {"tag_uuids": ["tag-iptv"], "keys": ["name"], "name_mode": "normalized"},
            {"disc.uk": None},
        )
        self.assertEqual(next(r for r in ignored if r["xmltv_id"] == "disc.uk")["status"], "ignored")

    def test_end_to_end_pipeline_grabber_and_json_ingest_socket(self):
        # 1. Start a mock UNIX domain socket receiver (simulating xmltv.sock)
        sock_path = os.path.join(self.tmp.name, "xmltv.sock")
        received_payloads = []
        stop_evt = threading.Event()

        def sock_server():
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            srv.bind(sock_path)
            srv.listen(5)
            srv.settimeout(0.2)
            while not stop_evt.is_set():
                try:
                    conn, _ = srv.accept()
                except socket.timeout:
                    continue
                chunks = []
                while True:
                    c = conn.recv(65536)
                    if not c:
                        break
                    chunks.append(c)
                conn.close()
                received_payloads.append(b"".join(chunks))
            srv.close()

        t = threading.Thread(target=sock_server, daemon=True)
        t.start()

        try:
            # Configure hub settings to use our mock socket and disable live TVH API binding call
            self.client.put("/api/settings", json={"xmltv_sock": sock_path, "enforce_tvh_bindings": "0"})

            # Seed TVH channel & tag cache
            self.app.state.db.save_tvh_cache(
                channels=[
                    {"uuid": "uuid-iptv-disc", "name": "Discovery Channel HD", "number": 125.0, "tags": ["tag-iptv"], "tvg_id": "disc.uk"},
                    {"uuid": "uuid-iptv-bbc1", "name": "BBC One HD", "number": 101.0, "tags": ["tag-iptv"], "tvg_id": "bbc1.uk"},
                ],
                tags=[{"uuid": "tag-iptv", "name": "IPTV"}],
            )

            # Write sample XMLTV file
            epg_file = os.path.join(self.tmp.name, "sample.xml")
            with open(epg_file, "wb") as f:
                f.write(SAMPLE_XMLTV)

            # Create Grabber via API
            g_resp = self.client.post(
                "/api/grabbers",
                json={
                    "name": "Test Local File",
                    "kind": "file",
                    "target": f"file://{epg_file}",
                    "cron": "0 */6 * * *",
                    "match_rule": {"tag_uuids": ["tag-iptv"], "keys": ["tvg_id", "name"], "name_mode": "normalized"},
                },
            )
            self.assertEqual(g_resp.status_code, 200)
            gid = g_resp.json()["id"]

            # Add two built-in post-processors: genre_dvb.py (xmltv) + sxxexx.py (json)
            p1 = self.client.post(
                "/api/postprocs",
                json={"name": "DVB Genres", "cmd": f"python3 {self.scripts_dir}/genre_dvb.py", "io_format": "xmltv", "position": 0},
            )
            p2 = self.client.post(
                "/api/postprocs",
                json={"name": "SxxExx Scraper", "cmd": f"python3 {self.scripts_dir}/sxxexx.py", "io_format": "json", "position": 1},
            )
            self.assertEqual(p1.status_code, 200)
            self.assertEqual(p2.status_code, 200)

            # Test step sample diff
            diff_resp = self.client.post(f"/api/postprocs/{p2.json()['id']}/test", json={"sample_xml": SAMPLE_XMLTV.decode()})
            self.assertTrue(diff_resp.json()["ok"])
            self.assertIn("S04E13", diff_resp.json()["after_preview"])

            # Run grabber synchronously (background=false)
            run_resp = self.client.post(f"/api/grabbers/{gid}/run?background=false")
            self.assertEqual(run_resp.status_code, 200)
            rdata = run_resp.json()
            self.assertTrue(rdata["ok"], rdata)
            self.assertEqual(rdata["channels_matched"], 2)
            self.assertEqual(rdata["programmes_out"], 2)

            # Verify pushed XMLTV has TVH UUIDs, DVB genres, and S04E13 xmltv_ns (3.12.)
            self.assertGreaterEqual(len(received_payloads), 1)
            pushed_xml = received_payloads[-1].decode("utf-8")
            self.assertIn('channel="uuid-iptv-disc"', pushed_xml)
            self.assertIn("Education / Science / Factual topics", pushed_xml)
            self.assertIn("Sports", pushed_xml)
            self.assertIn('<episode-num system="xmltv_ns">3.12.</episode-num>', pushed_xml)

            # Test Direct JSON EPG Ingestion endpoint
            tok_resp = self.client.post("/api/ingest/tokens", json={"label": "unit-test"})
            raw_token = tok_resp.json()["token"]

            ing_resp = self.client.post(
                "/api/v1/epg",
                headers={"Authorization": f"Bearer {raw_token}"},
                json={
                    "channels": [
                        {
                            "uuid": "uuid-iptv-bbc1",
                            "programmes": [
                                {
                                    "start": "2026-12-12T20:00:00Z",
                                    "stop": "2026-12-12T21:30:00Z",
                                    "title": {"eng": "Doctor Who", "deu": "Doctor Who DE"},
                                    "desc": {"eng": "Time travel adventure."},
                                    "episode": {"season": 2, "episode": 5, "onscreen": "S02E05"},
                                    "dvb_content": [16],
                                    "credits": {"director": ["Russell T Davies"], "actor": [{"name": "Ncuti Gatwa", "role": "The Doctor"}]},
                                    "images": [{"url": "https://example.com/dw.jpg", "type": "poster"}],
                                    "year": 2025,
                                    "new": True,
                                }
                            ],
                        },
                        {"uuid": "non-existent-uuid", "programmes": []},
                    ]
                },
            )
            self.assertEqual(ing_resp.status_code, 200)
            idata = ing_resp.json()
            self.assertTrue(idata["ok"])
            self.assertEqual(idata["accepted"], 1)
            self.assertEqual(len(idata["rejected"]), 1)
            self.assertEqual(idata["rejected"][0]["uuid"], "non-existent-uuid")

            pushed_json_xml = received_payloads[-1].decode("utf-8")
            self.assertIn('<title lang="deu">Doctor Who DE</title>', pushed_json_xml)
            self.assertIn("<category>Movie / drama</category>", pushed_json_xml)
            self.assertIn('<episode-num system="xmltv_ns">1.4.</episode-num>', pushed_json_xml)
            self.assertIn('role="The Doctor"', pushed_json_xml)

            # Verify Script Tasks CRUD + synchronous run
            t_resp = self.client.post("/api/tasks", json={"name": "Echo M3U Test", "cmd": "echo hello_m3u", "cron": "0 */4 * * *"})
            self.assertEqual(t_resp.status_code, 200)
            tid = t_resp.json()["id"]
            trun = self.client.post(f"/api/tasks/{tid}/run?background=false")
            self.assertEqual(trun.status_code, 200)
            self.assertTrue(trun.json()["ok"])
            tlist = self.client.get("/api/tasks").json()["tasks"]
            self.assertIn("hello_m3u", tlist[0]["last_log"])

            # Verify WebUI HTML loads cleanly
            ui_resp = self.client.get("/")
            self.assertEqual(ui_resp.status_code, 200)
            self.assertIn("TVH EPG Hub", ui_resp.text)
        finally:
            stop_evt.set()
            t.join(timeout=2)

    def test_05_security_auth_and_password_masking(self):
        import base64

        # 1. Password masking in /api/settings
        r = self.client.put("/api/settings", json={"tvh_user": "alice", "tvh_pass": "supersecret"})
        self.assertEqual(r.status_code, 200)
        s = r.json()["settings"]
        self.assertEqual(s["tvh_pass"], "")
        self.assertTrue(s["tvh_pass_set"])
        # Blank tvh_pass update must preserve stored password
        self.client.put("/api/settings", json={"tvh_user": "alice", "tvh_pass": ""})
        self.assertEqual(self.app.state.db.get_settings()["tvh_pass"], "supersecret")

        # 2. HTTP Basic Auth when EPGHUB_PASS is set (exempting /api/v1/epg Bearer route)
        old_u = os.environ.get("EPGHUB_USER")
        old_p = os.environ.get("EPGHUB_PASS")
        os.environ["EPGHUB_USER"] = "hubadmin"
        os.environ["EPGHUB_PASS"] = "s3cr3t!"
        try:
            self.assertEqual(self.client.get("/").status_code, 401)
            self.assertEqual(self.client.get("/api/settings").status_code, 401)

            bad = base64.b64encode(b"hubadmin:wrong").decode()
            self.assertEqual(self.client.get("/api/settings", headers={"Authorization": f"Basic {bad}"}).status_code, 401)

            good = base64.b64encode(b"hubadmin:s3cr3t!").decode()
            self.assertEqual(self.client.get("/api/settings", headers={"Authorization": f"Basic {good}"}).status_code, 200)

            # /api/v1/epg should still check Bearer auth (not Basic auth -> 401 Missing Bearer token, not Basic realm)
            ing = self.client.post("/api/v1/epg", json={"channels": []})
            self.assertEqual(ing.status_code, 401)
            self.assertIn("Bearer", ing.text)
        finally:
            if old_u is None:
                os.environ.pop("EPGHUB_USER", None)
            else:
                os.environ["EPGHUB_USER"] = old_u
            if old_p is None:
                os.environ.pop("EPGHUB_PASS", None)
            else:
                os.environ["EPGHUB_PASS"] = old_p


if __name__ == "__main__":
    unittest.main()
