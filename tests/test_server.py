import os
import socket
import threading
import time

from tinyhttp import App, Response
from tinyhttp.client import HTTPClient
from conftest import raw, running


def make_app(tmp_path=None):
    app = App()

    @app.route("/hello")
    def hello(req):
        return {"hi": req.query.get("name", "you")}

    @app.route("/users/<int:uid>/posts/<slug>", methods=["GET", "DELETE"])
    def post(req):
        return {"uid": req.params["uid"], "slug": req.params["slug"], "method": req.method}

    @app.route("/echo", methods=["POST"])
    def echo(req):
        return Response(req.body, 201, {"X-Len": str(len(req.body))}, "application/octet-stream")

    @app.route("/boom")
    def boom(req):
        raise RuntimeError("bug in a handler")

    @app.route("/stream")
    def stream(req):
        return Response((f"part {i}\n" for i in range(3)))

    if tmp_path:
        app.static("/files", str(tmp_path))
    return app


def test_routing_methods_and_errors():
    with running(make_app()) as srv:
        c = HTTPClient("127.0.0.1", srv.port)
        assert c.request("GET", "/hello?name=Asha")[2] == b'{"hi": "Asha"}'
        s, h, b = c.request("GET", "/users/42/posts/intro")
        assert b'"uid": 42' in b and b'"slug": "intro"' in b
        s, h, b = c.request("PUT", "/users/42/posts/intro")
        assert s == 405 and h.get("Allow") == "DELETE, GET, HEAD"
        assert c.request("GET", "/nope")[0] == 404
        assert c.request("GET", "/boom")[0] == 500                      # a buggy handler doesn't kill the server
        s, h, b = c.request("HEAD", "/hello")
        assert s == 200 and b == b"" and int(h.get("Content-Length")) > 0
        s, h, b = c.request("POST", "/echo", b"x" * 100_000)
        assert s == 201 and h.get("X-Len") == "100000" and len(b) == 100_000


def test_keep_alive_and_pipelining():
    with running(make_app()) as srv:
        c = HTTPClient("127.0.0.1", srv.port)
        c.request("GET", "/hello")
        first = c.sock
        for _ in range(20):
            c.request("GET", "/hello")
        assert c.sock is first                                           # one connection for all of them
        many = b"GET /hello HTTP/1.1\r\nHost: x\r\n\r\n" * 50 + b"GET /hello HTTP/1.1\r\nConnection: close\r\n\r\n"
        assert raw(srv.port, many).count(b"HTTP/1.1 200 OK") == 51
        assert raw(srv.port, b"GET /hello HTTP/1.0\r\n\r\n").startswith(b"HTTP/1.0 200 OK")


def test_chunked_streaming_response():
    with running(make_app()) as srv:
        s, h, b = HTTPClient("127.0.0.1", srv.port).request("GET", "/stream")
        assert h.get("Transfer-Encoding") == "chunked" and b == b"part 0\npart 1\npart 2\n"


def test_expect_100_continue():
    with running(make_app()) as srv:
        s = socket.create_connection(("127.0.0.1", srv.port))
        s.sendall(b"POST /echo HTTP/1.1\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n")
        assert s.recv(100).startswith(b"HTTP/1.1 100 Continue")
        s.sendall(b"data")
        assert b"201 Created" in s.recv(1000)
        s.close()


def test_static_files_etag_range_and_traversal(tmp_path):
    (tmp_path / "page.html").write_text("<h1>0123456789</h1>")
    (tmp_path.parent / "secret.txt").write_text("top secret")
    with running(make_app(tmp_path)) as srv:
        c = HTTPClient("127.0.0.1", srv.port)
        s, h, b = c.request("GET", "/files/page.html")
        assert s == 200 and h.get("Content-Type") == "text/html" and b == b"<h1>0123456789</h1>"
        assert c.request("GET", "/files/page.html", headers={"If-None-Match": h.get("ETag")})[0] == 304
        s, h, b = c.request("GET", "/files/page.html", headers={"Range": "bytes=4-7"})
        assert s == 206 and b == b"0123" and h.get("Content-Range") == "bytes 4-7/19"
        assert c.request("GET", "/files/page.html", headers={"Range": "bytes=-5"})[2] == b"</h1>"         # the last 5 bytes
        assert c.request("GET", "/files/page.html", headers={"Range": "bytes=99-"})[0] == 416
        assert b"top secret" not in raw(srv.port, b"GET /files/../secret.txt HTTP/1.1\r\n\r\n")
        assert b"top secret" not in raw(srv.port, b"GET /files/%2e%2e/secret.txt HTTP/1.1\r\n\r\n")


def test_slow_clients_are_cut_off_but_dont_block_others():
    with running(make_app(), request_timeout=1.0, keepalive_timeout=1.0) as srv:
        slow = socket.create_connection(("127.0.0.1", srv.port))
        slow.sendall(b"GET /hello HTTP/1.1\r\nX-Slow: ")                  # never finishes (slowloris)
        t0 = time.time()
        assert HTTPClient("127.0.0.1", srv.port).request("GET", "/hello")[0] == 200
        assert time.time() - t0 < 0.5                                     # others aren't waiting on it
        slow.settimeout(5)
        assert b"408" in slow.recv(1000)
        idle = HTTPClient("127.0.0.1", srv.port).connect()
        idle.request("GET", "/hello")
        time.sleep(2.2)
        assert idle.sock.recv(10) == b""                                  # idle keep-alive closed by server


def test_many_idle_connections_one_thread():
    with running(make_app()) as srv:
        socks = [socket.create_connection(("127.0.0.1", srv.port)) for _ in range(300)]
        t0 = time.time()
        assert HTTPClient("127.0.0.1", srv.port).request("GET", "/hello")[0] == 200
        assert time.time() - t0 < 0.5 and threading.active_count() < 10
        for s in socks:
            s.close()
