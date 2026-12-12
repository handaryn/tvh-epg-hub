#!/usr/bin/env python3
import os
import uvicorn

if __name__ == "__main__":
    host = os.environ.get("EPGHUB_HOST", "0.0.0.0")
    port = int(os.environ.get("EPGHUB_PORT", "8765"))
    uvicorn.run("tvh_epg_hub.app:app", host=host, port=port, reload=False)
