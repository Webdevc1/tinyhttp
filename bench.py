"""Benchmarks:
  1. tinyhttp vs Python's own http.server (ThreadingHTTPServer), same tiny JSON endpoint
  2. the load balancer in front of 3 backends, and what happens when one is killed mid-test

    python bench.py [--seconds 5] [--clients 32]
Servers run in their own processes; load comes from several client processes with keep-alive.
"""
import argparse
import json
import multiprocessing as mp
import os
import socket
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

from tinyhttp.client import HTTPClient  # noqa: E402

STDLIB_SERVER = r'''
import json, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True     # without this every response waits ~40 ms (Nagle + delayed ACK)
    def do_GET(self):
        body = json.dumps({"hi": "you"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a):
        pass
ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
'''


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_up(port):
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"nothing listening on {port}")


def start(args, port, env=None):
    p = subprocess.Popen([sys.executable, *args, str(port)], cwd=ROOT, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL, env={**os.environ, **(env or {})})
    wait_up(port)
    return p


def _worker(port, threads, seconds, path, out):
    lat, errors, lock = [], [0], threading.Lock()
    stop = time.time() + seconds

    def loop():
        c = HTTPClient("127.0.0.1", port, timeout=5)
        mine = []
        while time.time() < stop:
            t = time.perf_counter()
            try:
                s, _, _ = c.request("GET", path)
                if s != 200:
                    raise ConnectionError(s)
                mine.append(time.perf_counter() - t)
            except (OSError, ConnectionError, ValueError):
                with lock:
                    errors[0] += 1
                c.close()
        with lock:
            lat.extend(mine)
    ts = [threading.Thread(target=loop) for _ in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    out.put((lat, errors[0]))


def load(port, clients, seconds, path="/hello", procs=4):
    q = mp.Queue()
    ps = [mp.Process(target=_worker, args=(port, clients // procs, seconds, path, q)) for _ in range(procs)]
    for p in ps:
        p.start()
    lat, errors = [], 0
    for _ in ps:
        l, e = q.get()
        lat += l
        errors += e
    for p in ps:
        p.join()
    lat.sort()
    pct = lambda x: lat[min(len(lat) - 1, int(x * len(lat)))] * 1000 if lat else float("nan")
    return {"rps": len(lat) / seconds, "p50": pct(0.5), "p99": pct(0.99), "errors": errors, "n": len(lat)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=5)
    ap.add_argument("--clients", type=int, default=32)
    a = ap.parse_args()
    print(f"{os.cpu_count()} CPU cores, {a.clients} keep-alive clients, {a.seconds:.0f}s per run\n")
    print("| Server | Requests/s | p50 latency | p99 latency | Errors |")
    print("| --- | --- | --- | --- | --- |")
    for name, args in [("tinyhttp (1 thread, event loop)", ["examples/app.py"]),
                       ("http.server ThreadingHTTPServer (thread per connection)", ["-c", STDLIB_SERVER])]:
        port = free_port()
        p = start(args, port)
        r = load(port, a.clients, a.seconds)
        p.terminate()
        print(f"| {name} | {r['rps']:,.0f} | {r['p50']:.1f} ms | {r['p99']:.1f} ms | {r['errors']} |")

    ports = [free_port() for _ in range(3)]
    backends = [start(["examples/app.py"], p, {"NAME": f"b{i}"}) for i, p in enumerate(ports)]
    lb_port = free_port()
    lb = subprocess.Popen([sys.executable, "-m", "tinyhttp.balancer", *[f"127.0.0.1:{p}" for p in ports], "--port",
                           str(lb_port), "--interval", "0.5"], cwd=ROOT, stdout=subprocess.DEVNULL)
    wait_up(lb_port)
    r = load(lb_port, a.clients, a.seconds)
    print(f"| load balancer -> 3 tinyhttp backends | {r['rps']:,.0f} | {r['p50']:.1f} ms | {r['p99']:.1f} ms | {r['errors']} |")

    def killer():
        time.sleep(a.seconds / 3)
        backends[1].terminate()
    threading.Thread(target=killer).start()
    r = load(lb_port, a.clients, a.seconds)
    status = json.loads(HTTPClient("127.0.0.1", lb_port).request("GET", "/__lb")[2])
    print(f"\nFailover: backend b1 killed {a.seconds / 3:.1f}s into a {a.seconds:.0f}s run:")
    print(f"  {r['n']:,} requests answered, {r['errors']} failed; the balancer retried {status['retries']} request(s) on another backend")
    print("  " + ", ".join(f"{b['name']}: {'up' if b['healthy'] else 'DOWN'}, served {b['served']:,}" for b in status["backends"]))
    lb.terminate()
    for p in backends:
        p.terminate()


if __name__ == "__main__":
    main()
