# TVH EPG Hub

Standalone Python EPG Hub + WebUI implementing the EPG improvements discussed in [tvheadend.org/d/9542-thoughts-on-improving-epg](https://tvheadend.org/d/9542-thoughts-on-improving-epg) — works immediately with any live Tvheadend server via its REST API and `xmltv.sock`, without recompiling Tvheadend.

## Features

1. **Multi-Instance Built-in `url` / `file://` / `pipe://` XMLTV Grabbers**
   - Add unlimited grabber instances with per-grabber cron schedules, custom HTTP headers, priority, and timeouts.
   - Automatic magic-byte decompression for `.gz`, `.zip`, `.xz`, and `.zip` containing `.gz`.
   - Test Fetch (shows compression, byte sizes, channel/programme counts) and live SSE-streamed Run Now logs.

2. **Tag-Scoped Per-Grabber Channel Mapping (with SD/HD/50FPS/UHD Fan-Out)**
   - Restrict each grabber's auto-matching to specific **Tvheadend Channel Tags** (so satellite and IPTV channels never collide).
   - Select and reorder matching keys (`tvg_id`, `number`, `name`), toggle `require_all`, and choose name strictness (`exact`, `normalized`, or `fuzzy` with RapidFuzz threshold slider).
   - Automatically fans out one XMLTV channel across all matching quality variants (`SD`, `HD`, `50FPS`, `UHD`, `4K`) while keeping `+1` timeshift channels strictly separate.
   - Instant dry-run preview (streams only the XMLTV `<channel>` header), per-channel manual overrides/ignores, and deterministic 1:1 `/api/epggrab/channel` UUID binding via TVH's API.

3. **Ordered Post-Processing Script Pipeline**
   - Chain global or per-grabber scripts that receive XMLTV or JSON on `stdin` and output enriched XMLTV/JSON on `stdout` before channel matching.
   - Built-in scripts included in `scripts/`:
     - `genre_dvb.py` — maps categories to Tvheadend's exact 10 DVB `content_type` genre strings.
     - `sxxexx.py` — scrapes `S04E13` / `Season X Episode Y` / `4x13` into `xmltv_ns` + `onscreen`.
     - `tvdb_enrich.py` — enriches shows with TVDB v4 posters, release years, and overviews (with persistent token & title caching).
     - `tmdb_enrich.py` — enriches movies & TV series with TMDB posters, years, and overviews.
     - `translate.py` — adds multilingual translations via LibreTranslate or local Ollama.
   - Interactive **Test Step on Sample** with unified before/after diff.

4. **Direct JSON EPG Ingestion (`POST /api/v1/epg`)**
   - Bearer-token-authenticated JSON endpoint accepting direct 1:1 TVH channel UUIDs (zero fuzzy matching).
   - Full support for multilingual `title`/`subtitle`/`desc`, `episode`, `dvb_content`, `credits`, `images`, `rating`, `year`, `new`.

5. **Scripts / Tasks Scheduler**
   - Schedule and live-run custom M3U playlist/mux/EPG helper scripts with cron schedules, timeouts, custom environment variables, and live SSE-streamed output.

## Quick Start

```bash
git clone https://github.com/handaryn/tvh-epg-hub.git
cd tvh-epg-hub
pip install -r requirements.txt
python3 run.py
# Open WebUI at http://127.0.0.1:8765
```

Configure your Tvheadend URL, credentials, and `xmltv.sock` path in the **Logs & Settings** tab (or via environment variables `TVH_URL`, `TVH_USER`, `TVH_PASS`, `TVH_XMLTV_SOCK`, `EPGHUB_PORT`).

## Security & Authentication

Because grabbers (`pipe://`), post-processors, and **Scripts / Tasks** execute shell commands on the host, **do not expose port `8765` to the public internet**, and enable HTTP Basic Auth on LAN deployments:

```bash
export EPGHUB_USER=admin
export EPGHUB_PASS="your-strong-password"
python3 run.py
```

- When `EPGHUB_PASS` is set, the WebUI (`/`) and all admin `/api/*` endpoints require HTTP Basic Auth (verified with constant-time `hmac.compare_digest`).
- `POST /api/v1/epg` remains authenticated via its own SHA-256-hashed **Bearer API tokens** (so Home Assistant, scripts, and external pushers continue working without Basic Auth).
- `GET /api/settings` masks `tvh_pass` and never returns it in plaintext; saving settings with a blank password keeps the stored password intact.
- Lock down local runtime files on the host: `chmod 700 data && chmod 600 data/*`.

## Direct JSON EPG Ingest Example (`POST /api/v1/epg`)

1. Open the **JSON Ingest API** tab in the WebUI and click **Generate Token** (copy the raw token — it is shown once and stored SHA-256 hashed).
2. Find the target channel's Tvheadend UUID (shown in the **Mapping** tab or via TVH's `/api/channel/grid`).
3. Push programmes directly via `curl` (or any script / automation):

```bash
curl -X POST http://127.0.0.1:8765/api/v1/epg \
  -H "Authorization: Bearer YOUR_TOKEN_HERE" \
  -H "Content-Type: application/json" \
  -d '{
    "channels": [
      {
        "uuid": "YOUR_TVH_CHANNEL_UUID",
        "programmes": [
          {
            "start": "2026-12-13T20:00:00Z",
            "stop": "2026-12-13T21:00:00Z",
            "title": { "eng": "Live Event Title" },
            "desc": { "eng": "Event description pushed directly via JSON." },
            "episode": { "season": 1, "episode": 4, "onscreen": "S01E04" },
            "dvb_content": [64],
            "images": [{ "url": "https://example.com/poster.jpg", "type": "poster" }],
            "year": 2026,
            "new": true
          }
        ]
      }
    ]
  }'
```

### Home Assistant `rest_command` Example (e.g. Live Camera Alerts)

```yaml
# configuration.yaml
rest_command:
  tvh_epg_push:
    url: "http://<HUB_IP>:8765/api/v1/epg"
    method: POST
    headers:
      Authorization: !secret tvh_epg_token   # "Bearer <YOUR_TOKEN>"
      Content-Type: "application/json"
    payload: >
      {
        "channels": [{
          "uuid": "<TVH_CAMERA_CHANNEL_UUID>",
          "programmes": [{
            "start": "{{ start }}",
            "stop": "{{ stop }}",
            "title": { "eng": "{{ title }}" },
            "desc": { "eng": "{{ desc }}" }
          }]
        }]
      }
```

## Run Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT
