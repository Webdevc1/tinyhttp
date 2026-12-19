import threading
import time
from collections import Counter

import pytest

from tinyhttp import App, Response
from tinyhttp.balancer import Backend, LoadBalancer
from tinyhttp.client import HTTPClient
from tinyhttp.server import Server


def backend_app(name, delay=0.0, seen=None):
    app = App()

    @app.route("/health")
    def health(req):
        return {"ok": True}

    @app.route("/who", methods=["GET", "POST"])
    def who(req):
        if delay:
            time.sleep(delay)
        if seen is not None:
            seen.append(req.headers.get("X-Forwarded-For"))
        return {"name": name}
    return app


class Cluster:
    def __init__(self, n=3, strategy="round_robin", weights=None, delays=None, interval=0.2):
        self.servers, self.threads, self.seen = [], [], []
        for i in range(n):
            self.start_backend(i, (delays or [0] * n)[i])
        weights = weights or [1] * n
        self.lb = LoadBalancer([Backend("127.0.0.1", s.port, w) for s, w in zip(self.servers, weights)], strategy,
                               port=0, interval=interval).bind()
        threading.Thread(target=self.lb.serve_forever, daemon=True).start()

    def start_backend(self, i, delay=0.0, port=0):
        srv = Server(backend_app(f"b{i}", delay, self.seen), port=port).bind()
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        if i < len(self.servers):
            self.servers[i] = srv
        else:
            self.servers.append(srv)
        return srv

    def kill(self, i):
        self.servers[i].stop()
        time.sleep(0.6)

    def who(self, client=None, method="GET"):
        c = client or HTTPClient("127.0.0.1", self.lb.port)
        s, h, b = c.request(method, "/who")
        return s, (b.decode().split('"')[-2] if s == 200 else None)

    def close(self):
        self.lb.stop()
        for s in self.servers:
            s.stop()


@pytest.fixture
def cluster():
    made = []

    def make(**kw):
        c = Cluster(**kw)
        made.append(c)
        return c
    yield make
    for c in made:
        c.close()


def test_round_robin_spreads_evenly(cluster):
    c = cluster()
    counts = Counter(c.who()[1] for _ in range(30))
    assert counts == {"b0": 10, "b1": 10, "b2": 10}


def test_smooth_weighted_round_robin(cluster):
    c = cluster(n=2, strategy="weighted", weights=[3, 1])
    order = [c.who()[1] for _ in range(8)]
    assert Counter(order) == {"b0": 6, "b1": 2}
    assert order[:4] in (["b0", "b0", "b1", "b0"], ["b0", "b1", "b0", "b0"])   # interleaved, not b0 b0 b0 b1


def test_least_connections_avoids_the_slow_backend(cluster):
    c = cluster(n=2, strategy="least_conn", delays=[0.3, 0.0])
    results = []
    threads = [threading.Thread(target=lambda: results.append(c.who()[1])) for _ in range(12)]
    for t in threads:
        t.start()
        time.sleep(0.02)
    for t in threads:
        t.join()
    counts = Counter(results)
    assert counts["b1"] > counts["b0"] * 2


def test_ip_hash_is_sticky_and_moves_only_the_dead_backends_clients(cluster):
    c = cluster(strategy="ip_hash")
    lb = c.lb
    ips = [f"10.0.{i // 250}.{i % 250}" for i in range(1000)]
    before = {}
    for ip in ips:
        b = lb.choose(ip)
        b.active -= 1
        before[ip] = b
    assert all(lb.choose(ip) is before[ip] for ip in ips[:50])
    dead = lb.backends[0]
    dead.healthy = False
    moved = 0
    for ip in ips:
        b = lb.choose(ip)
        if b is not before[ip]:
            moved += 1
            assert before[ip] is dead                       # only the dead backend's clients move
    assert 0 < moved < 600


def test_failover_without_errors_and_recovery(cluster):
    c = cluster(interval=0.2)
    port = c.servers[1].port
    c.kill(1)
    results = [c.who() for _ in range(20)]
    assert all(s == 200 for s, _ in results)                # every request still answered
    assert "b1" not in {n for _, n in results}
    assert not c.lb.backends[1].healthy
    c.start_backend(1, port=port)                            # it comes back...
    time.sleep(1.0)
    assert c.lb.backends[1].healthy                          # ...health checks notice
    assert "b1" in {c.who()[1] for _ in range(6)}


def test_all_down_gives_503_and_headers_are_forwarded(cluster):
    c = cluster(n=1)
    s, _ = c.who()
    assert s == 200 and c.seen[-1] == "127.0.0.1"           # X-Forwarded-For carries the client's address
    c.kill(0)
    assert c.who()[0] == 503
    status = HTTPClient("127.0.0.1", c.lb.port).request("GET", "/__lb")
    assert b'"healthy": false' in status[2]
