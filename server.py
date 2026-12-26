#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""本機預覽與互動伺服器 (Local WSGI Server on http://127.0.0.1:8788)"""

import os
import sys
import webbrowser
from wsgiref.simple_server import make_server

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from api.app import app


def main():
    port = int(os.environ.get("PORT", "8788"))
    host = "127.0.0.1"
    url = f"http://{host}:{port}/"
    print(f"光通訊產業週報本機伺服器啟動於：{url}")
    print("按 Ctrl+C 可結束伺服器")
    if "--no-browser" not in sys.argv:
        try:
            webbrowser.open(url)
        except Exception:
            pass
    with make_server(host, port, app) as httpd:
        httpd.serve_forever()


if __name__ == "__main__":
    main()
