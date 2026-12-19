"""A reverse-proxy load balancer: clients talk to it, it forwards each request to a backend.

Choosing a backend (all skip backends that are down):
  round_robin   in turn: 1, 2, 3, 1, 2, 3, ...
  least_conn    the one with the fewest requests in flight right now (good when requests vary
                a lot in cost: a slow backend automatically gets less)
  weighted      round robin in proportion to weights, interleaved smoothly (nginx's "smooth
                weighted round robin": weights 3:1 give a, a, b, a ... not a, a, a, b)
  ip_hash       consistent hashing of the client's IP: the same client keeps hitting the same
                backend (sticky sessions), and when a backend dies only ITS clients move

Knowing who is down:
  active   a background thread GETs /health on every backend every `interval` seconds;
           `fall` failures in a row mark it down, `rise` successes bring it back
  passive  a request that can't connect marks the backend down at once
A failed request is retried on another backend when that's safe: always if it never reached
the backend (connection refused), and for idempotent methods (GET, HEAD, PUT, DELETE, OPTIONS)
otherwise. A POST that may have been processed is NOT retried, because it could run twice.
"""
import bisect
import hashlib
import json
import queue
import socket
import threading
import time

from .http import HTTPError, Headers, RequestParser, Response
from .client import HTTPClient

IDEMPOTENT = {"GET", "HEAD", "PUT", "DELETE", "OPTIONS"}
HOP_BY_HOP = {"connection", "keep-alive", "proxy-connection", "transfer-encoding", "te", "trailer", "upgrade"}


class Backend:
    def __init__(self, host, port, weight=1):
        self.host, self.port, self.weight = host, port, weight
        self.healthy = True
        self.active = 0
        self.fails = self.passes = 0
        self.served = self.errors = 0
        self.current = 0                                   # smooth weighted round robin state
        self.pool = queue.LifoQueue()                      # idle keep-alive connections

    @property
    def name(self):
        return f"{self.host}:{self.port}"

    def get_conn(self, timeout):
        try:
            return self.pool.get_nowait()
        except queue.Empty:
            return HTTPClient(self.host, self.port, timeout).connect()

    def put_conn(self, c):
        if c.sock is not None and self.pool.qsize() < 32:
            self.pool.put(c)

    def drop_pool(self):
        while True:
            try:
                self.pool.get_nowait().close()
            except queue.Empty:
                return


class LoadBalancer:
    def __init__(self, backends, strategy="round_robin", host="127.0.0.1", port=8080, health_path="/health",
                 interval=1.0, fall=2, rise=2, timeout=5.0, vnodes=100):
        self.backends = [b if isinstance(b, Backend) else Backend(*b) for b in backends]
        self.strategy, self.host, self.port = strategy, host, port
        self.health_path, self.interval, self.fall, self.rise, self.timeout = health_path, interval, fall, rise, timeout
        self.lock = threading.Lock()
        self.rr = 0
        self.ring = sorted((self._hash(f"{b.name}#{i}"), b) for b in self.backends for i in range(vnodes))
        self.ring_keys = [h for h, _ in self.ring]
        self.running = False
        self.retries = 0

    @staticmethod
    def _hash(s):
        return int.from_bytes(hashlib.md5(s.encode()).digest()[:8], "big")

    # ---- picking a backend --------------------------------------------------------------------
    def choose(self, client_ip="", exclude=()):
        with self.lock:
            live = [b for b in self.backends if b.healthy and b not in exclude]
            if not live:
                return None
            if self.strategy == "least_conn":
                low = min(b.active for b in live)
                cands = [b for b in live if b.active == low]
                self.rr += 1
                b = cands[self.rr % len(cands)]
            elif self.strategy == "weighted":
                total = sum(b.weight for b in live)
                for x in live:
                    x.current += x.weight
                b = max(live, key=lambda x: x.current)
                b.current -= total
            elif self.strategy == "ip_hash":
                i = bisect.bisect(self.ring_keys, self._hash(client_ip))
                for k in range(len(self.ring)):               # walk clockwise to the first live node
                    cand = self.ring[(i + k) % len(self.ring)][1]
                    if cand in live:
                        b = cand
                        break
            else:
                self.rr += 1
                b = live[self.rr % len(live)]
            b.active += 1
            return b

    def _mark(self, b, ok):
        with self.lock:
            if ok:
                b.fails, b.passes = 0, b.passes + 1
                if not b.healthy and b.passes >= self.rise:
                    b.healthy = True
            else:
                b.passes, b.fails = 0, b.fails + 1
                if b.healthy and b.fails >= self.fall:
                    b.healthy = False
                    b.drop_pool()

    # ---- forwarding ---------------------------------------------------------------------------------
    def forward(self, req, client_ip):
        headers = {k: v for k, v in req.headers if k.lower() not in HOP_BY_HOP and k.lower() != "content-length"}
        prior = req.headers.get("X-Forwarded-For")
        headers["X-Forwarded-For"] = f"{prior}, {client_ip}" if prior else client_ip
        headers["X-Forwarded-Host"] = req.headers.get("Host", "")
        tried = []
        while True:
            b = self.choose(client_ip, tried)
            if b is None:
                return Response({"error": "no healthy backend"}, 503)
            tried.append(b)
            sent = False
            try:
                conn = b.get_conn(self.timeout)
                try:
                    sent = True
                    status, h, body = conn.request(req.method, req.target, req.body, headers)
                except (ConnectionError, OSError):
                    conn.close()                          # a pooled connection may have gone stale: once more, fresh
                    conn = HTTPClient(b.host, b.port, self.timeout).connect()
                    status, h, body = conn.request(req.method, req.target, req.body, headers)
                b.put_conn(conn)
                with self.lock:
                    b.served += 1
                    b.active -= 1
                out = Headers([(k, v) for k, v in h if k.lower() not in HOP_BY_HOP | {"content-length", "date", "server"}])
                out.set("X-Backend", b.name)
                return Response(body, status, out)
            except (ConnectionError, OSError):
                with self.lock:
                    b.errors += 1
                    b.active -= 1
                    b.fails = self.fall                   # passive check: down right away
                self._mark(b, False)
                refused = not sent
                if (req.method in IDEMPOTENT or refused) and len(tried) < len(self.backends):
                    self.retries += 1
                    continue
                return Response({"error": f"backend {b.name} failed"}, 502)

    def status(self):
        return {"strategy": self.strategy, "retries": self.retries,
                "backends": [{"name": b.name, "healthy": b.healthy, "active": b.active, "served": b.served,
                              "errors": b.errors, "weight": b.weight} for b in self.backends]}

    # ---- health checks ---------------------------------------------------------------------------------
    def _health_loop(self):
        while self.running:
            for b in self.backends:
                try:
                    c = HTTPClient(b.host, b.port, timeout=min(1.0, self.interval)).connect()
                    status, _, _ = c.request("GET", self.health_path, headers={"Connection": "close"})
                    c.close()
                    self._mark(b, status == 200)
                except (ConnectionError, OSError):
                    self._mark(b, False)
            time.sleep(self.interval)

    # ---- accepting clients (a thread per client connection) -------------------------------------------------
    def _client(self, sock, addr):
        parser = RequestParser()
        sock.settimeout(30)
        try:
            while True:
                req = parser.next()
                if req is None:
                    data = sock.recv(65536)
                    if not data:
                        return
                    parser.feed(data)
                    if parser.wants_continue:
                        sock.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
                    continue
                if req.path == "/__lb":
                    resp = Response(self.status())
                else:
                    resp = self.forward(req, addr[0])
                keep = req.keep_alive
                sock.sendall(resp.head_bytes(req.version, keep) + (b"" if req.method == "HEAD" else b"".join(resp.chunks())))
                if not keep:
                    return
        except HTTPError as e:
            try:
                sock.sendall(Response({"error": str(e)}, e.status).head_bytes(keep_alive=False))
            except OSError:
                pass
        except OSError:
            pass
        finally:
            sock.close()

    def bind(self):
        self.lsock = socket.socket()
        self.lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.lsock.bind((self.host, self.port))
        self.lsock.listen(1024)
        self.port = self.lsock.getsockname()[1]
        return self

    def serve_forever(self):
        if not hasattr(self, "lsock"):
            self.bind()
        self.running = True
        threading.Thread(target=self._health_loop, daemon=True).start()
        self.lsock.settimeout(0.5)
        while self.running:
            try:
                sock, addr = self.lsock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=self._client, args=(sock, addr), daemon=True).start()
        self.lsock.close()

    def stop(self):
        self.running = False


def main():
    import argparse
    p = argparse.ArgumentParser(description="tinyhttp load balancer")
    p.add_argument("backends", nargs="+", help="host:port[:weight] ...")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--strategy", default="round_robin", choices=["round_robin", "least_conn", "weighted", "ip_hash"])
    p.add_argument("--interval", type=float, default=1.0)
    a = p.parse_args()
    bs = []
    for spec in a.backends:
        parts = spec.split(":")
        bs.append(Backend(parts[0], int(parts[1]), int(parts[2]) if len(parts) > 2 else 1))
    lb = LoadBalancer(bs, a.strategy, port=a.port, interval=a.interval).bind()
    print(f"load balancer on http://127.0.0.1:{lb.port} -> {', '.join(b.name for b in bs)} ({a.strategy}); status at /__lb", flush=True)
    try:
        lb.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
