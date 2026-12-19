"""HTTP/1.1 messages: an incremental request parser, a response parser, and response bytes.

The parser is fed whatever arrived from the socket and hands back complete requests, so it
copes with a request split over many packets AND with several requests in one packet
(pipelining). Bodies come either with Content-Length or in chunked transfer encoding.
Hostile input is refused with the right status: 400 malformed, 413 body too large,
431 headers too large, 501 unknown transfer encoding.
"""
import email.utils
import json as jsonlib
from urllib.parse import parse_qs, unquote, urlsplit

REASONS = {100: "Continue", 200: "OK", 201: "Created", 204: "No Content", 206: "Partial Content",
           301: "Moved Permanently", 302: "Found", 304: "Not Modified", 400: "Bad Request", 403: "Forbidden",
           404: "Not Found", 405: "Method Not Allowed", 408: "Request Timeout", 413: "Payload Too Large",
           416: "Range Not Satisfiable", 431: "Request Header Fields Too Large", 500: "Internal Server Error",
           501: "Not Implemented", 502: "Bad Gateway", 503: "Service Unavailable", 504: "Gateway Timeout",
           505: "HTTP Version Not Supported"}
TOKEN = set("!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")


class HTTPError(Exception):
    def __init__(self, status, message=""):
        super().__init__(message or REASONS.get(status, ""))
        self.status = status


class Headers:
    """Case-insensitive, keeps the original order and repeated headers."""

    def __init__(self, items=()):
        self.items = list(items)

    def get(self, name, default=None):
        name = name.lower()
        for k, v in self.items:
            if k.lower() == name:
                return v
        return default

    def get_all(self, name):
        name = name.lower()
        return [v for k, v in self.items if k.lower() == name]

    def set(self, name, value):
        self.remove(name)
        self.items.append((name, value))

    def add(self, name, value):
        self.items.append((name, value))

    def remove(self, name):
        name = name.lower()
        self.items = [(k, v) for k, v in self.items if k.lower() != name]

    def __contains__(self, name):
        return self.get(name) is not None

    def __iter__(self):
        return iter(self.items)


class Request:
    def __init__(self, method, target, version, headers, body=b"", client=None):
        self.method, self.target, self.version, self.headers = method, target, version, headers
        self.body, self.client = body, client
        parts = urlsplit(target)
        self.path = unquote(parts.path) or "/"
        self.query = {k: v[0] if len(v) == 1 else v for k, v in parse_qs(parts.query).items()}
        self.params = {}

    @property
    def keep_alive(self):
        conn = (self.headers.get("Connection") or "").lower()
        if self.version == "HTTP/1.0":
            return "keep-alive" in conn
        return "close" not in conn

    def json(self):
        return jsonlib.loads(self.body or b"null")

    def __repr__(self):
        return f"<Request {self.method} {self.target}>"


class Response:
    def __init__(self, body=b"", status=200, headers=None, content_type=None):
        if isinstance(body, (dict, list)):
            body, content_type = jsonlib.dumps(body).encode(), content_type or "application/json"
        elif isinstance(body, str):
            body, content_type = body.encode(), content_type or "text/plain; charset=utf-8"
        self.body, self.status = body, status
        self.headers = headers if isinstance(headers, Headers) else Headers((headers or {}).items())
        if content_type:
            self.headers.set("Content-Type", content_type)

    @property
    def streaming(self):
        return not isinstance(self.body, (bytes, bytearray))

    def head_bytes(self, version="HTTP/1.1", keep_alive=True, head_only=False):
        h = self.headers
        h.set("Date", email.utils.formatdate(usegmt=True))
        h.set("Server", "tinyhttp")
        if self.streaming:
            h.set("Transfer-Encoding", "chunked")
            h.remove("Content-Length")
        elif "Content-Length" not in h and self.status not in (204, 304) and self.status >= 200:
            h.set("Content-Length", str(len(self.body)))
        h.set("Connection", "keep-alive" if keep_alive else "close")
        lines = [f"{version} {self.status} {REASONS.get(self.status, 'Unknown')}"] + [f"{k}: {v}" for k, v in h]
        return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")

    def chunks(self):
        """Body as wire bytes: one piece, or chunked-encoded pieces for a generator body."""
        if not self.streaming:
            yield bytes(self.body)
            return
        for piece in self.body:
            if isinstance(piece, str):
                piece = piece.encode()
            if piece:
                yield b"%x\r\n" % len(piece) + piece + b"\r\n"
        yield b"0\r\n\r\n"


def _parse_head(block, max_headers=100):
    lines = block.split(b"\r\n")
    try:
        start = lines[0].decode("latin-1")
    except UnicodeDecodeError:
        raise HTTPError(400, "bad request line")
    parts = start.split(" ")
    if len(parts) != 3 or not parts[0] or not set(parts[0]) <= TOKEN:
        raise HTTPError(400, "bad request line")
    method, target, version = parts
    if version not in ("HTTP/1.1", "HTTP/1.0"):
        raise HTTPError(505 if version.startswith("HTTP/") else 400)
    if not (target.startswith("/") or target == "*" or target.startswith("http")):
        raise HTTPError(400, "bad request target")
    headers = Headers()
    if len(lines) - 1 > max_headers:
        raise HTTPError(431, "too many headers")
    for line in lines[1:]:
        if line[:1] in (b" ", b"\t"):
            raise HTTPError(400, "obsolete header folding")
        name, sep, value = line.partition(b":")
        if not sep or not name or not set(name.decode("latin-1")) <= TOKEN:
            raise HTTPError(400, "bad header line")
        headers.add(name.decode("latin-1"), value.strip().decode("latin-1"))
    return method, target, version, headers


class RequestParser:
    def __init__(self, max_header=16 * 1024, max_body=10 * 1024 * 1024):
        self.buf = bytearray()
        self.max_header, self.max_body = max_header, max_body
        self.pending = None                    # (method, target, version, headers) awaiting its body
        self.wants_continue = False

    def feed(self, data):
        self.buf += data

    @property
    def mid_request(self):
        return bool(self.buf) or self.pending is not None

    def next(self):
        """A complete Request, or None if more bytes are needed."""
        if self.pending is None:
            while self.buf.startswith(b"\r\n"):            # tolerate stray CRLF between requests
                del self.buf[:2]
            end = self.buf.find(b"\r\n\r\n")
            if end < 0:
                if len(self.buf) > self.max_header:
                    raise HTTPError(431)
                return None
            if end > self.max_header:
                raise HTTPError(431)
            head = bytes(self.buf[:end])
            del self.buf[:end + 4]
            self.pending = _parse_head(head)
            hdrs = self.pending[3]
            self.wants_continue = (hdrs.get("Expect") or "").lower() == "100-continue"
        method, target, version, headers = self.pending
        te = (headers.get("Transfer-Encoding") or "").lower()
        if te:
            if te != "chunked":
                raise HTTPError(501, "only chunked transfer encoding is supported")
            body = self._chunked()
            if body is None:
                return None
        else:
            lengths = set(headers.get_all("Content-Length"))
            if len(lengths) > 1:
                raise HTTPError(400, "conflicting Content-Length")
            n = lengths.pop() if lengths else "0"
            if not n.isdigit():
                raise HTTPError(400, "bad Content-Length")
            n = int(n)
            if n > self.max_body:
                raise HTTPError(413)
            if len(self.buf) < n:
                return None
            body = bytes(self.buf[:n])
            del self.buf[:n]
        self.pending, self.wants_continue = None, False
        return Request(method, target, version, headers, body)

    def _chunked(self):
        pos, body = 0, bytearray()
        while True:
            end = self.buf.find(b"\r\n", pos)
            if end < 0:
                return None
            size_txt = self.buf[pos:end].split(b";")[0].strip()
            try:
                size = int(size_txt, 16)
            except ValueError:
                raise HTTPError(400, "bad chunk size")
            if len(body) + size > self.max_body:
                raise HTTPError(413)
            start = end + 2
            if size == 0:
                trailer_end = self.buf.find(b"\r\n", start)        # skip trailers until an empty line
                while trailer_end >= 0 and trailer_end != start:
                    start = trailer_end + 2
                    trailer_end = self.buf.find(b"\r\n", start)
                if trailer_end < 0:
                    return None
                del self.buf[:trailer_end + 2]
                return bytes(body)
            if len(self.buf) < start + size + 2:
                return None
            body += self.buf[start:start + size]
            if self.buf[start + size:start + size + 2] != b"\r\n":
                raise HTTPError(400, "bad chunk terminator")
            pos = start + size + 2


def read_response(sock_file, method="GET"):
    """Read one HTTP response from a buffered socket file. -> (status, Headers, body)."""
    line = sock_file.readline(65537)
    if not line:
        raise ConnectionError("connection closed before the response")
    parts = line.decode("latin-1").rstrip("\r\n").split(" ", 2)
    if len(parts) < 2 or not parts[0].startswith("HTTP/"):
        raise ConnectionError(f"bad status line: {line[:80]!r}")
    status = int(parts[1])
    headers = Headers()
    while True:
        h = sock_file.readline(65537)
        if h in (b"\r\n", b"\n", b""):
            break
        k, _, v = h.decode("latin-1").partition(":")
        headers.add(k.strip(), v.strip())
    if method == "HEAD" or status in (204, 304) or 100 <= status < 200:
        return status, headers, b""
    if (headers.get("Transfer-Encoding") or "").lower() == "chunked":
        body = bytearray()
        while True:
            size = int(sock_file.readline().split(b";")[0].strip(), 16)
            if size == 0:
                while sock_file.readline() not in (b"\r\n", b"\n", b""):
                    pass
                return status, headers, bytes(body)
            body += sock_file.read(size)
            sock_file.readline()
    if "Content-Length" in headers:
        n = int(headers.get("Content-Length"))
        body = sock_file.read(n)
        if len(body) < n:
            raise ConnectionError("connection closed mid-body")
        return status, headers, body
    return status, headers, sock_file.read()             # body ends when the connection closes
