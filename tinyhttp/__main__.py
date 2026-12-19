"""python -m tinyhttp [port] [directory]   serve a folder of files (like python -m http.server)"""
import os
import sys

from .server import App, serve

port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
root = sys.argv[2] if len(sys.argv) > 2 else "."
app = App()
app.static("", root)


@app.route("/")
def index(req):
    files = sorted(os.listdir(root))
    links = "".join(f'<li><a href="/{f}">{f}</a></li>' for f in files if os.path.isfile(os.path.join(root, f)))
    return f"<h1>Files</h1><ul>{links}</ul>", 200, None, "text/html"


serve(app, "127.0.0.1", port)
