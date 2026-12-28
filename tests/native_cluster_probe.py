#!/usr/bin/python3
"""CI-only native health and isolation probe; installed only by cluster CI."""
import os
import socketserver
import time

assert 11000<=os.getuid()<=59999 and os.getgid()==os.getuid()
assert not os.environ.get("NGINX_QA_MANAGED_CLUSTER_CONFIG")
assert not os.access("/managed-artifacts",os.R_OK|os.X_OK)
assert not os.access("/cluster-config",os.R_OK|os.X_OK)
assert os.path.isfile("fixture") and os.path.isfile(".git/HEAD")
port=int(os.environ["NGINX_QA_MANAGED_PORT"])
started=time.monotonic()


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.recv(2048)
        self.request.sendall(b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n")


with socketserver.TCPServer(("127.0.0.1",port),Handler) as server:
    server.timeout=0.5
    while time.monotonic()-started<20:
        server.handle_request()
