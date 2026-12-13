#!/usr/bin/env python3
"""webdl-bridge: Stremio addon that exposes Jackett torznab hoster links
resolved through the TorBox webdl API (with server-side rar/zip extraction).
"""

from webdl_bridge.app import BridgeApp
from webdl_bridge.http_server import run_server


def main():
    app = BridgeApp.from_env()
    run_server(app)


if __name__ == "__main__":
    main()
