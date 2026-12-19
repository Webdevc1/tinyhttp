# TinyHTTP

An HTTP/1.1 web server built on raw sockets: one thread, one event loop, no frameworks. It comes
with a **load balancer** that spreads traffic over several servers and keeps working when one
of them dies. Pure Python, no dependencies.

```python
from tinyhttp import App
from tinyhttp.server import serve

app = App()

@app.route("/users/<int:uid>")
def user(req):
    return {"id": req.params["uid"], "agent": req.headers.get("User-Agent")}

app.static("/files", "public")
serve(app, port=8000)
```

```
python examples/app.py 8001 &  python examples/app.py 8002 &  python examples/app.py 8003 &
python -m tinyhttp.balancer 127.0.0.1:8001 127.0.0.1:8002 127.0.0.1:8003 --port 8080 --strategy least_conn
curl localhost:8080/hello        # answered by whichever backend the balancer picks
curl localhost:8080/__lb         # live status of every backend
```

## Results

`python bench.py` on a 2-core machine, with 32 keep-alive clients for 5 seconds each:

| Server | Requests/s | p50 latency | p99 latency | Errors |
| --- | --- | --- | --- | --- |
| **tinyhttp** (1 thread, event loop) | **16,402** | 1.9 ms | 3.8 ms | 0 |
| Python's `http.server` (a thread per connection) | 9,042 | 2.5 ms | 10.5 ms | 0 |
| load balancer → 3 tinyhttp backends | 4,936 | 5.8 ms | 17.3 ms | 0 |

**Failover test:** backend b1 was killed 1.7 s into a 5 s run.
- **Errors:** 26,024 requests were answered, **0 failed**. The balancer retried 9 in-flight
  requests on the other two backends and took b1 out of rotation.
- **Fairness:** the per-backend "served" counts it reports are cumulative since start-up. The two
  survivors ended level (19,807 / 19,806).

Notes:
- **tinyhttp vs `http.server`.** tinyhttp serves 1.8x the requests with a 2.8x lower p99, on a
  single thread.
- **The balancer.** It adds a network hop and uses a thread per client. On a 2-core machine that
  is shared with the 3 backends and the load generator, it becomes the bottleneck.
- **A trap found while benchmarking.** Out of the box, Python's `http.server` managed only
  **654 requests/s with a 44 ms median latency**. It writes the headers and the body in two
  separate `send()` calls. TCP's Nagle algorithm then holds back the second one until the
  client acknowledges the first, and the client delays its ACK by ~40 ms. The table above turns
  that off (`TCP_NODELAY`) to be fair. tinyhttp avoids the problem by building each response in
  one buffer and setting `TCP_NODELAY` on every connection.

## The server (`server.py`, `http.py`)

**One thread for everything.** Instead of one thread per connection, every socket is
registered with the OS's readiness notifier: `selectors`, which is epoll on Linux and select on
Windows. Each pass of the loop goes like this:
1. sleep until some sockets are readable or writable;
2. read what arrived and feed it to that connection's parser;
3. run the handler for every complete request;
4. queue the response bytes and write them as fast as that client accepts them.

A slow client never holds up the others, and 300 idle connections cost no threads (tested).
This is the design of nginx and Node.js.

**HTTP/1.1 features:**
- **Parsing.** The parser is incremental: a request split over many packets, or 50 requests
  pipelined in one packet, both work (tested by splitting at every byte).
- **Bodies.** Bodies come with `Content-Length` or `Transfer-Encoding: chunked`. Handlers can
  stream responses back with chunked encoding.
- **Connections.** Keep-alive, the HTTP/1.0 vs 1.1 defaults, `Connection: close`,
  `Expect: 100-continue`, `HEAD`.
- **Routing.** Routes support path parameters (`/users/<int:id>/posts/<slug>`) and return 405
  with an `Allow` header.
- **Static files.** MIME types, `ETag` + `If-None-Match` → `304 Not Modified`, byte ranges
  (`Range: bytes=4-7` → `206`, out of range → `416`). Path traversal (`/../`, `%2e%2e`) is
  blocked.

**Defending itself:**
- **Malformed input** gets the right error: 400 bad request, 413 body too large, 431 headers too
  large, 501 unknown encoding, 505 wrong HTTP version.
- **Slowloris.** A client that starts a request and never finishes it is answered with
  `408 Request Timeout` and disconnected.
- **Idle keep-alive connections** are closed after 5 seconds.
- **A crashing handler** returns `500`; the server keeps going.

## The load balancer (`balancer.py`)

**Choosing a backend** (`--strategy`):

| Strategy | Picks | Good for |
| --- | --- | --- |
| `round_robin` | each backend in turn | identical backends, similar requests |
| `least_conn` | the backend with the fewest requests in flight | requests of very different cost: a slow backend automatically gets less (tested) |
| `weighted` | smooth weighted round robin (nginx's algorithm) | bigger machines get more; weights 3:1 interleave as `a b a a`, not `a a a b` |
| `ip_hash` | consistent hashing of the client's IP on a ring with 100 virtual nodes per backend | sticky sessions; when a backend dies **only its** clients move (tested over 1,000 IPs) |

**Knowing who's alive:**
- **Active checks.** A background thread calls `GET /health` on every backend each second.
  2 failures in a row take a backend out; 2 successes bring it back.
- **Passive checks.** A request that can't connect takes the backend out immediately.

**Retries without doing things twice.**
- **Safe to retry.** A request that never reached a backend (connection refused) is always
  retried on another one, and so are idempotent methods (`GET`, `PUT`, `DELETE`, ...).
- **Not retried.** A `POST` that may already have been processed gets `502`. Retrying it could
  charge a card twice.
- **No backends left.** `503`.

**Proxy details.** `X-Forwarded-For` and `X-Forwarded-Host` are added, hop-by-hop headers
(`Connection`, `Transfer-Encoding`, ...) are stripped, and backend connections are kept alive
in a pool.

## Tests

```
pip install pytest
python -m pytest -q
```

There are 24 tests:
- the parser split at every byte, and 9 kinds of bad request;
- routing, keep-alive, 51 pipelined requests, chunked streaming, `100-continue`;
- static files with ETag/Range, and path traversal;
- slowloris and idle timeouts, and 300 idle connections on one thread;
- every balancing strategy;
- failover with zero errors and recovery through health checks;
- `503` and `X-Forwarded-For`.

## Limits

- No TLS (put it behind a TLS terminator), no HTTP/2, no WebSockets.
- Handlers run on the event loop thread, so a handler that blocks for a long time blocks
  everyone. The usual fix is a worker pool.
