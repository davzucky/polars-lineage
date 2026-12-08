from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import polars as pl
import pytest


@pytest.fixture
def http_files() -> Iterator[str]:
    data = pl.DataFrame({"x": [2], "year": [1999]})
    parquet = BytesIO()
    data.write_parquet(parquet)
    ipc = data.write_ipc(None)
    assert ipc is not None

    class Handler(BaseHTTPRequestHandler):
        def respond(self, body: bool) -> None:
            raw = parquet.getvalue() if self.path.endswith(".parquet") else ipc.getvalue()
            if self.path.startswith("/bucket?list-type=2"):
                prefix = parse_qs(urlsplit(self.path).query)["prefix"][0]
                names = (
                    ("partition=2024/a", "partition=2025/b") if prefix == "hive/" else ("a", "b")
                )
                entries = "".join(
                    f"<Contents><Key>{prefix}{name}.ipc</Key>"
                    "<LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                    f"<Size>{len(raw)}</Size><ETag>fixture</ETag></Contents>"
                    for name in names
                )
                raw = (
                    f"<ListBucketResult><Name>bucket</Name><Prefix>{prefix}</Prefix>"
                    f"<IsTruncated>false</IsTruncated>{entries}</ListBucketResult>"
                ).encode()
            start, end = 0, len(raw) - 1
            requested = self.headers.get("Range")
            if requested:
                left, right = requested.removeprefix("bytes=").split("-")
                if left:
                    start = int(left)
                    if right:
                        end = min(end, int(right))
                else:
                    start = max(0, len(raw) - int(right))
            self.send_response(206 if requested else 200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", '"fixture"')
            self.send_header("Last-Modified", "Sun, 06 Nov 1994 08:49:37 GMT")
            if requested:
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(raw)}")
            self.send_header("Content-Length", str(end - start + 1))
            self.end_headers()
            if body:
                self.wfile.write(raw[start : end + 1])

        def do_GET(self) -> None:
            self.respond(True)

        def do_HEAD(self) -> None:
            self.respond(False)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()
