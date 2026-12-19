"""A demo app: python examples/app.py [port]"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from tinyhttp import App, Response  # noqa: E402
from tinyhttp.server import serve  # noqa: E402

app = App()
notes = {}


@app.route("/")
def index(req):
    return Response("<h1>tinyhttp</h1><p>Try /hello, /api/notes, /stream, /static/app.py</p>", content_type="text/html")


@app.route("/hello")
def hello(req):
    return {"message": f"Hello, {req.query.get('name', 'world')}!", "server": os.environ.get("NAME", "tinyhttp")}


@app.route("/health")
def health(req):
    return {"ok": True}


@app.route("/api/notes", methods=["GET", "POST"])
def notes_api(req):
    if req.method == "POST":
        nid = len(notes) + 1
        notes[nid] = req.json()
        return {"id": nid, **notes[nid]}, 201
    return [{"id": k, **v} for k, v in notes.items()]


@app.route("/api/notes/<int:nid>", methods=["GET", "DELETE"])
def note(req):
    nid = req.params["nid"]
    if nid not in notes:
        return {"error": "no such note"}, 404
    if req.method == "DELETE":
        notes.pop(nid)
        return Response(b"", 204)
    return notes[nid]


@app.route("/stream")
def stream(req):
    def gen():
        for i in range(5):
            yield f"tick {i}\n"
            time.sleep(0.01)
    return Response(gen(), content_type="text/plain")


app.static("/static", os.path.dirname(os.path.abspath(__file__)))

if __name__ == "__main__":
    serve(app, "127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 8000)
