import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

from iot_pipeline.gateway import FileGateway, WebHdfs


def reading(site, ts):
    return {"device_id": f"{site}-d", "site": site, "ts": ts, "temperature": 1.0}


def test_gateway_takes_only_its_sites_and_cuts_a_file_per_minute():
    g = FileGateway({"site-06"})
    assert g.add(reading("site-01", 0), 1_000) is False
    assert g.add(reading("site-06", 0), 61_000) is True
    g.add(reading("site-06", 1), 90_000)
    assert g.due(119_999) == []
    files = g.due(120_000)
    assert [name for name, _ in files] == ["site-06-1970-01-01T00-01.jsonl"]
    lines = files[0][1].decode().splitlines()
    assert [json.loads(line)["ts"] for line in lines] == [0, 1]
    assert g.due(130_000) == []  # nothing new


class FakeHdfs(BaseHTTPRequestHandler):
    files: dict = {}

    def log_message(self, *args):
        pass

    def do_PUT(self):  # noqa: N802
        url = urlparse(self.path)
        q = parse_qs(url.query)
        path = url.path.removeprefix("/webhdfs/v1")
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        if q["op"] == ["CREATE"] and "datanode" not in q:  # NameNode: redirect
            self.send_response(307)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}{url.path}?op=CREATE&datanode=1")
            self.end_headers()
        elif q["op"] == ["CREATE"]:  # DataNode: store
            FakeHdfs.files[path] = body
            self.send_response(201)
            self.end_headers()
        elif q["op"] == ["RENAME"]:
            FakeHdfs.files[q["destination"][0]] = FakeHdfs.files.pop(path)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"boolean": true}')


def test_webhdfs_create_follows_redirect_then_rename():
    server = HTTPServer(("127.0.0.1", 0), FakeHdfs)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        hdfs = WebHdfs(f"http://127.0.0.1:{server.server_port}")
        hdfs.create("/landing/.a.tmp", b"x\n")
        hdfs.rename("/landing/.a.tmp", "/landing/a.jsonl")
        assert FakeHdfs.files == {"/landing/a.jsonl": b"x\n"}
    finally:
        server.shutdown()
