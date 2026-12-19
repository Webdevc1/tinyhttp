import pytest

from tinyhttp.http import HTTPError, RequestParser


def parse_all(data, cut=None):
    p, out = RequestParser(max_header=1024, max_body=1000), []
    pieces = [data] if cut is None else [data[:cut], data[cut:]]
    for piece in pieces:
        p.feed(piece)
        while (r := p.next()) is not None:
            out.append(r)
    return out


WIRE = (b"POST /api/items?x=1&y=two HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\n\r\nhello"
        b"GET /a%20b HTTP/1.1\r\nHost: a\r\n\r\n"
        b"PUT /c HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;ext=1\r\nde\r\n0\r\nX-Trailer: t\r\n\r\n")


def test_pipelined_requests_split_at_every_byte():
    for cut in range(len(WIRE) + 1):
        reqs = parse_all(WIRE, cut)
        assert [(r.method, r.path, r.body) for r in reqs] == [("POST", "/api/items", b"hello"), ("GET", "/a b", b""),
                                                               ("PUT", "/c", b"abcde")]
        assert reqs[0].query == {"x": "1", "y": "two"}


@pytest.mark.parametrize("data,status", [
    (b"GARBAGE\r\n\r\n", 400),
    (b"GET / HTTP/2.0\r\n\r\n", 505),
    (b"GET / HTTP/1.1\r\nBad Header\r\n\r\n", 400),
    (b"GET / HTTP/1.1\r\nX: " + b"a" * 2000 + b"\r\n\r\n", 431),
    (b"POST / HTTP/1.1\r\nContent-Length: 5000\r\n\r\n", 413),
    (b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nab", 400),
    (b"POST / HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n", 501),
    (b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n", 400),
    (b"GET / HTTP/1.1\r\nX: 1\r\n folded\r\n\r\n", 400),
])
def test_bad_requests_get_the_right_status(data, status):
    with pytest.raises(HTTPError) as e:
        parse_all(data)
    assert e.value.status == status


def test_keep_alive_rules():
    r10, r11, close = parse_all(b"GET / HTTP/1.0\r\n\r\nGET / HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\nConnection: close\r\n\r\n")
    assert not r10.keep_alive and r11.keep_alive and not close.keep_alive
