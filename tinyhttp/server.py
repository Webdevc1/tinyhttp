"""The server: one thread, non-blocking sockets and an event loop (selectors = epoll/kqueue/select).

Instead of a thread per connection, every socket is registered with the OS's readiness
notifier. The loop sleeps until some sockets are readable or writable, does a little work on
each, and goes back to sleep. Thousands of idle keep-alive connections then cost no threads
at all; this is how nginx and Node.js work.

Per connection: bytes in -> parser -> complete requests -> handler -> response bytes queued in
an output buffer -> written as the socket accepts them (a slow client never blocks the others).
Idle keep-alive connections are closed after `keepalive_timeout`; a client that starts a
request and never finishes it (the "slowloris" attack) is cut off after `request_timeout`.
"""
import mimetypes
import os
import re
import selectors
import socket
import time
import traceback

from .http import HTTPError, REASONS, Request, RequestParser, Response


class App:
    """Routes: @app.route("/users/<int:id>", methods=["GET"]) and app.static("/files", "dir")."""

    def __init__(self):
        self.routes = []

    def route(self, pattern, methods=("GET",)):
        regex = "^" + re.sub(r"<(?:(int|path):)?(\w+)>",
                             lambda m: f"(?P<{m.group(2)}>{'[0-9]+' if m.group(1) == 'int' else '.+' if m.group(1) == 'path' else '[^/]+'})",
                             pattern) + "$"
        conv = {m.group(1): int for m in re.finditer(r"<int:(\w+)>", pattern)}

        def register(fn):
            self.routes.append((re.compile(regex), set(m.upper() for m in methods) | ({"HEAD"} if "GET" in methods else set()), fn, conv))
            return fn
        return register

    def static(self, prefix, directory):
        root = os.path.realpath(directory)

        @self.route(prefix.rstrip("/") + "/<path:file>", methods=("GET",))
        def serve(req):
            return static_file(req, root, req.params["file"])

    def __call__(self, req):
        allowed = set()
        for regex, methods, fn, conv in self.routes:
            m = regex.match(req.path)
            if not m:
                continue
            if req.method not in methods:
                allowed |= methods
                continue
            req.params = {k: conv.get(k, str)(v) for k, v in m.groupdict().items()}
            result = fn(req)
            if isinstance(result, Response):
                return result
            if isinstance(result, tuple):
                return Response(*result)
            return Response(result)
        if allowed:
            return Response({"error": "method not allowed"}, 405, {"Allow": ", ".join(sorted(allowed))})
        return Response({"error": "not found", "path": req.path}, 404)


def static_file(req, root, rel):
    """Files with ETag/304 revalidation and byte ranges (206), never escaping `root`."""
    path = os.path.realpath(os.path.join(root, rel))
    if not path.startswith(root + os.sep) or not os.path.isfile(path):
        return Response({"error": "not found"}, 404)
    st = os.stat(path)
    etag = f'"{st.st_size:x}-{st.st_mtime_ns:x}"'
    ctype = mimetypes.guess_type(path)[0] or "application/octet-stream"
    headers = {"ETag": etag, "Accept-Ranges": "bytes", "Cache-Control": "no-cache"}
    if req.headers.get("If-None-Match") == etag:
        return Response(b"", 304, headers)
    with open(path, "rb") as f:
        data = f.read()
    rng = req.headers.get("Range")
    m = re.fullmatch(r"bytes=(\d*)-(\d*)", rng or "")
    if m and (m.group(1) or m.group(2)):
        size = len(data)
        if m.group(1):
            start, end = int(m.group(1)), int(m.group(2)) if m.group(2) else size - 1
        else:
            start, end = max(0, size - int(m.group(2))), size - 1
        if start >= size or start > end:
            return Response(b"", 416, {"Content-Range": f"bytes */{size}"})
        end = min(end, size - 1)
        return Response(data[start:end + 1], 206, {**headers, "Content-Range": f"bytes {start}-{end}/{size}"}, ctype)
    return Response(data, 200, headers, ctype)


class Conn:
    __slots__ = ("sock", "addr", "parser", "out", "close_after", "last_active", "started", "events", "sent_continue")

    def __init__(self, sock, addr):
        self.sock, self.addr = sock, addr
        self.parser = RequestParser()
        self.out = bytearray()
        self.close_after = False
        self.last_active = self.started = time.monotonic()
        self.events = selectors.EVENT_READ
        self.sent_continue = False


class Server:
    def __init__(self, app, host="127.0.0.1", port=8000, keepalive_timeout=5.0, request_timeout=10.0,
                 max_connections=10000, log=False):
        self.app, self.host, self.port = app, host, port
        self.keepalive_timeout, self.request_timeout = keepalive_timeout, request_timeout
        self.max_connections, self.log = max_connections, log
        self.sel = selectors.DefaultSelector()
        self.conns = {}
        self.running = False
        self.requests_served = 0

    def bind(self):
        self.lsock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.lsock.bind((self.host, self.port))
        self.lsock.listen(1024)
        self.lsock.setblocking(False)
        self.port = self.lsock.getsockname()[1]
        self.sel.register(self.lsock, selectors.EVENT_READ, None)
        return self

    def serve_forever(self):
        if not hasattr(self, "lsock"):
            self.bind()
        self.running = True
        last_sweep = time.monotonic()
        try:
            while self.running:
                for key, mask in self.sel.select(timeout=0.5):
                    if key.data is None:
                        self._accept()
                        continue
                    conn = key.data
                    if mask & selectors.EVENT_READ:
                        self._read(conn)
                    if mask & selectors.EVENT_WRITE and conn.sock.fileno() != -1:
                        self._write(conn)
                now = time.monotonic()
                if now - last_sweep > 0.5:
                    self._sweep(now)
                    last_sweep = now
        finally:
            for c in list(self.conns.values()):
                self._close(c)
            self.sel.unregister(self.lsock)
            self.lsock.close()
            self.sel.close()

    def stop(self):
        self.running = False

    # ---- events -----------------------------------------------------------------------------
    def _accept(self):
        for _ in range(64):                               # drain the backlog a bit at a time
            try:
                sock, addr = self.lsock.accept()
            except (BlockingIOError, InterruptedError):
                return
            if len(self.conns) >= self.max_connections:
                sock.close()
                continue
            sock.setblocking(False)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn = Conn(sock, addr)
            self.conns[sock.fileno()] = conn
            self.sel.register(sock, selectors.EVENT_READ, conn)

    def _read(self, conn):
        try:
            data = conn.sock.recv(65536)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            return self._close(conn)
        if not data:
            return self._close(conn)
        if conn.close_after:
            return
        conn.last_active = time.monotonic()
        if not conn.parser.mid_request:
            conn.started = conn.last_active
        conn.parser.feed(data)
        try:
            while not conn.close_after:
                req = conn.parser.next()
                if req is None:
                    if conn.parser.wants_continue and not conn.sent_continue:
                        conn.out += b"HTTP/1.1 100 Continue\r\n\r\n"
                        conn.sent_continue = True
                    break
                conn.sent_continue = False
                req.client = conn.addr
                self._respond(conn, req)
                if not conn.parser.mid_request:
                    conn.started = time.monotonic()
        except HTTPError as e:
            self._error(conn, e.status, str(e))
        self._want_write(conn)

    def _respond(self, conn, req):
        try:
            resp = self.app(req)
        except HTTPError as e:
            resp = Response({"error": str(e)}, e.status)
        except Exception:
            traceback.print_exc()
            resp = Response({"error": "internal server error"}, 500)
        keep = req.keep_alive
        conn.out += resp.head_bytes(req.version, keep, head_only=req.method == "HEAD")
        if req.method != "HEAD":
            for piece in resp.chunks():
                conn.out += piece
        self.requests_served += 1
        if self.log:
            print(f"{conn.addr[0]} {req.method} {req.target} {resp.status}", flush=True)
        if not keep:
            conn.close_after = True

    def _error(self, conn, status, message):
        body = f'{{"error": "{REASONS.get(status, "")}: {message}"}}'.encode()
        conn.out += (f"HTTP/1.1 {status} {REASONS.get(status, '')}\r\nContent-Type: application/json\r\n"
                     f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode() + body
        conn.close_after = True

    def _want_write(self, conn):
        want = selectors.EVENT_READ | (selectors.EVENT_WRITE if conn.out else 0)
        if conn.out:
            self._write(conn)                             # try right away; most responses fit
            want = selectors.EVENT_READ | (selectors.EVENT_WRITE if conn.out else 0)
        if conn.sock.fileno() != -1 and want != conn.events:
            conn.events = want
            self.sel.modify(conn.sock, want, conn)

    def _write(self, conn):
        try:
            while conn.out:
                n = conn.sock.send(conn.out)
                del conn.out[:n]
        except (BlockingIOError, InterruptedError):
            pass
        except OSError:
            return self._close(conn)
        conn.last_active = time.monotonic()
        if not conn.out:
            if conn.close_after:
                return self._close(conn)
            if conn.events & selectors.EVENT_WRITE:
                conn.events = selectors.EVENT_READ
                self.sel.modify(conn.sock, conn.events, conn)

    def _sweep(self, now):
        for conn in list(self.conns.values()):
            if conn.out:
                continue
            if conn.parser.mid_request and now - conn.started > self.request_timeout:
                self._error(conn, 408, "request took too long")
                self._want_write(conn)
            elif not conn.parser.mid_request and now - conn.last_active > self.keepalive_timeout:
                self._close(conn)

    def _close(self, conn):
        fd = conn.sock.fileno()
        if fd == -1:
            return
        self.conns.pop(fd, None)
        try:
            self.sel.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        conn.sock.close()


def serve(app, host="127.0.0.1", port=8000, **kw):
    s = Server(app, host, port, **kw).bind()
    print(f"tinyhttp listening on http://{host}:{s.port}", flush=True)
    try:
        s.serve_forever()
    except KeyboardInterrupt:
        pass
