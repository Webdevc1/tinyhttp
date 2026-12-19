"""A small blocking HTTP/1.1 client with keep-alive (used by the load balancer, tests and bench)."""
import socket

from .http import read_response


class HTTPClient:
    def __init__(self, host, port, timeout=5.0):
        self.host, self.port, self.timeout = host, port, timeout
        self.sock = self.file = None

    def connect(self):
        self.sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.file = self.sock.makefile("rb")
        return self

    def request(self, method, path, body=b"", headers=None):
        if self.sock is None:
            self.connect()
        hdrs = {"Host": f"{self.host}:{self.port}", "Content-Length": str(len(body))}
        hdrs.update(headers or {})
        head = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items()) + "\r\n"
        self.sock.sendall(head.encode("latin-1") + body)
        status, h, data = read_response(self.file, method)
        if (h.get("Connection") or "").lower() == "close":
            self.close()
        return status, h, data

    def close(self):
        if self.file:
            self.file.close()
        if self.sock:
            self.sock.close()
        self.sock = self.file = None
