"""Check public HTTPS calls against a synthetic loopback peer only."""

import gzip
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import time

from basic_cases import check_basic
from event_cases import check_events
from stock_cases import check_stocks

ROOT = Path(__file__).resolve().parents[1]
HOST = "data.alpaca.markets"
STACK = ["stack", "--stack-yaml", ROOT / "stack.yaml", "--lock-file", "error-on-write"]
EMPTY = b'{"bars":{},"next_page_token":null}'
MORE = b'{"bars":{},"next_page_token":"private+/="}'
LIMIT = 8 * 1024 * 1024
INTERIM = (b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\nX-RateLimit-Remaining: 0\r\n\r\n"
           b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 199 Other\r\n\r\n")


def build(work, threaded):
    sources = ROOT / "test" / "runtime"
    shutil.copy(sources / "loopback.c", work)
    exe = work / ("threaded" if threaded else "default")
    subprocess.run(STACK + [
        "exec", "--", "ghc", "-Wall", "-Werror", "-i", f"-i{sources}", "-static", "-hide-all-packages",
        "-package", "base", "-package", "time", "-package", "text", "-package", "containers",
        "-package", "alpaca-market-data-api",
        "-package", "alpaca-market-data-client", "-outputdir", work / "obj",
        *(["-threaded"] if threaded else []), sources / "History.hs", work / "loopback.c",
        "-optc-DHISTORY_PEER", "-optl-Wl,--wrap=getaddrinfo,--wrap=socket,--wrap=connect",
        "-o", exe,
    ], cwd=ROOT, check=True)
    return exe


def server(work):
    cert, key = work / "cert.pem", work / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=" + HOST, "-addext", "subjectAltName=DNS:" + HOST,
        "-keyout", key, "-out", cert,
    ], check=True, stderr=subprocess.PIPE)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    key.unlink()
    return ctx, cert


def request(peer, market, more=False, target=None, anonymous=False):
    data = b""
    while not data.endswith(b"\r\n\r\n"):
        chunk = peer.recv(4096)
        assert chunk and len(data) < 16384, "incomplete or oversized request"
        data += chunk
    start, *lines = data.strip().split(b"\r\n")
    headers = dict(line.split(b": ", 1) for line in lines)
    assert len({key.lower() for key in headers}) == len(lines), "duplicate request header"
    assert headers[b"Host"] == HOST.encode()
    assert headers[b"Accept"] == b"application/json"
    assert not {b"authorization", b"transfer-encoding", b"end-user-id"} & {key.lower() for key in headers}
    assert headers.get(b"Content-Length", b"0") == b"0"
    token = b"&page_token=private%2B%2F%3D" if more else b""
    if market != "crypto" and not anonymous:
        path = target or (b"/v2/stocks/bars?symbols=AAPL%2CMSFT&limit=1&sort=asc" + token
                          + b"&timeframe=1Day&adjustment=split&feed=iex")
        assert headers[b"APCA-API-KEY-ID"] == b"test-id"
        assert headers[b"APCA-API-SECRET-KEY"] == b"test-secret"
        assert data.count(b"test-id") == data.count(b"test-secret") == 1
    else:
        path = target or (b"/v1beta3/crypto/us/bars?symbols=BTC%2FUSD&limit=1&sort=asc"
                          + token + b"&timeframe=1Day")
        assert not any(key.lower().startswith(b"apca-") for key in headers)
    assert start == b"GET " + path + b" HTTP/1.1", "unexpected method, target or filters"


def response(status=200, body=EMPTY, headers=b""):
    return (f"HTTP/1.1 {status} Test\r\nContent-Length: {len(body)}\r\n".encode()
            + headers + b"\r\n" + body)


def compressed(body):
    return response(body=body, headers=b"Content-Encoding: GZip\r\n")


def exercise(exe, ctx, cert, market, scenario, replies, expected, targets=None):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(8)
        env = {"PEER_PORT": str(listener.getsockname()[1]), "SSL_CERT_FILE": str(cert)}
        with subprocess.Popen([exe, market, scenario], env=env, cwd=exe.parent, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
            try:
                previous = None
                index = 0
                for connection in replies:
                    sock, _ = listener.accept()
                    with sock:
                        sock.settimeout(20)
                        with ctx.wrap_socket(sock, server_side=True) as peer:
                            for reply in connection:
                                first = previous is None
                                request(peer, market, more=not first and scenario not in ("shared", "cancel"),
                                        target=targets[index] if targets else None,
                                        anonymous=scenario == "anonymous")
                                index += 1
                                now = time.monotonic()
                                if previous is not None:
                                    gap = {"shared": 0.49, "feedback": 0.98}.get(scenario, 0.32)
                                    assert now - previous >= gap, "unpaced GET"
                                previous = now
                                if reply is None:  # Close a reused connection before its final status.
                                    break
                                if reply.startswith(INTERIM):
                                    peer.sendall(reply[:34])
                                    reply = reply[34:]
                                peer.sendall(reply)
                                if first and scenario.startswith("close-"):
                                    assert not peer.recv(1), "continued on a closing connection"
                                if first and scenario.startswith("delimited"):
                                    # End the body with TLS close_notify.
                                    try:
                                        peer.unwrap().close()
                                    except OSError:
                                        # A reciprocal alert is optional on peer EOF.
                                        pass
                                if scenario in ("timeout", "cancel") and reply.endswith(b"partial"):
                                    assert not peer.recv(1), "unexpected request during body read"
                                    delay = time.monotonic() - now
                                    if scenario == "timeout":
                                        assert 14 <= delay < 19, delay
                                    else:
                                        assert delay < 3, delay
                out, err = proc.communicate(timeout=6)
            finally:
                if proc.poll() is None:
                    proc.kill()
            assert proc.returncode == 0, (proc.returncode, out, err)
            assert targets is None or index == len(targets)
            assert out.splitlines() == expected, out
            assert err.splitlines() == ["resolve", "socket", "connect"] * len(replies), err
            print("PASS", exe.name, market, scenario, *expected, flush=True)


def main():
    if not __debug__:
        raise RuntimeError("run without Python optimization to enable assertions")
    subprocess.run(STACK + ["build", "alpaca-market-data-client:lib", "--ghc-options=-Werror"],
                   cwd=ROOT, check=True)
    with tempfile.TemporaryDirectory(dir=ROOT / ".stack-work") as directory:
        work = Path(directory)
        ctx, cert = server(work)
        for threaded in (False, True):
            exe = build(work, threaded)

            def check(scenario, replies, *expected, market="crypto", targets=None):
                exercise(exe, ctx, cert, market, scenario, replies, list(expected), targets)

            check_stocks(check, response, INTERIM, LIMIT, threaded)
            check_basic(check, response, INTERIM, LIMIT, threaded)
            check_events(check, response, INTERIM, LIMIT, threaded)
            for family in ("stock", "crypto"):
                check("pages", [[INTERIM + response(body=MORE), INTERIM + response()]], "Right 2",
                      market=family)
                check("forbidden", [[INTERIM + response(403, b"private body")]],
                      "Left (HistoryStatus 403)", market=family)
            # The 100-line limit includes Content-Length and the terminating blank line.
            padding = b"X-Pad: x\r\n" * 97
            for name, headers in (
                ("lower", b"Connection: close\r\n"),
                ("title", b"Connection: Close\r\n"),
                ("list", b"Connection: X-Hop,\tcLoSe , other\r\n"),
                ("repeated", b"Connection: keep-alive\r\ncOnNeCtIoN: CLOSE\r\n"),
                ("last-field", padding + b"Connection: Close\r\n"),
            ):
                check("close-" + name, [[response(body=MORE, headers=headers)], [response()]], "Right 2")
            check("too-many-fields", [[response(headers=padding + b"X: y\r\nX: z\r\n")]],
                  "Left HistoryTransportError")
            for name, coding in (("chunked", b" chunked"), ("chunked-tabs", b"\tChUnKeD \t")):
                head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding:" + coding + b"\r\n"
                chunks = b"\r\n%x\r\n" % len(MORE) + MORE + b"\r\n0\r\n\r\n"
                closing = INTERIM + head + b"Connection: Close\r\n" + chunks
                check("close-" + name, [[closing], [response()]], "Right 2", market="stock")
                check("persistent-" + name, [[head + chunks, response()]], "Right 2")
            chunked_head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            content_chunk = b"%x\r\n" % len(EMPTY) + EMPTY + b"\r\n"
            check("chunk-trailers", [[chunked_head + content_chunk + b"0;end=yes\r\nX-Note: done\r\n\r\n"]],
                  "Right 1")
            for name, end in (("chunk-size", b"0xyz\r\n\r\n"), ("chunk-crlf", b"0\n\r\n")):
                check(name, [[chunked_head + content_chunk + end]], "Left HistoryTransportError")
            check("equal-lengths", [[response(headers=b"Content-Length: %d\r\n" % len(EMPTY))]],
                  "Right 1")
            check("conflicting-lengths", [[response(headers=b"Content-Length: %d\r\n" % (len(EMPTY) + 1))]],
                  "Left HistoryTransportError")
            check("keep-alive", [[response(body=MORE, headers=b"Connection: x-close\r\n"), response()]],
                  "Right 2")
            for version in (b"1.0", b"1.1"):
                status = b"HTTP/" + version + b" 200 OK\r\n"
                check("delimited-" + version.decode(), [[status + b"\r\n" + MORE], [response()]], "Right 2")
                check("delimited-close-" + version.decode(), [[status + b"Connection: close\r\n\r\n" + EMPTY]],
                      "Right 1")
            member = gzip.compress(EMPTY)
            check("split", [[compressed(gzip.compress(EMPTY[:8]) + gzip.compress(EMPTY[8:]))]], "Right 1")
            check("invalid-json-tail", [[compressed(member + gzip.compress(b"not JSON"))]],
                  "Left MalformedHistoryPage")
            check("truncated", [[compressed(member[:-8])]], "Left HistoryTransportError")
            check("trailing", [[compressed(member + b"garbage")]], "Left HistoryTransportError")
            check("combined-limit", [[compressed(member + gzip.compress(b" " * (LIMIT + 1 - len(EMPTY))))]],
                  "Left HistoryBodyTooLarge")
            if not threaded:
                continue
            feedback = (b"Date: Tue, 14 Nov 2023 22:13:20 GMT\r\nX-RateLimit-Remaining: 0\r\n"
                        b"X-RateLimit-Reset: 1700000001\r\n")
            check("feedback", [[response(body=MORE, headers=feedback), response()]], "Right 2")
            check("upgrade", [[response(101)]], "Left HistoryTransportError")
            check("cycle", [[response(body=MORE), response(body=MORE)]], "Left RepeatedPageToken")
            check("stale", [[response(body=MORE), None]], "Left HistoryTransportError")
            check("shared", [[response()], [response()]], "Right 1", "Right 1")
            for status in (302, 400, 401, 500):
                check(str(status), [[response(status, b"private body", b"Location: https://example.invalid/\r\n")]],
                      f"Left (HistoryStatus {status})")
            quota = (b"X-RateLimit-Limit: 45\r\nX-RateLimit-Remaining: 0\r\n"
                     b"X-RateLimit-Reset: 1700000012\r\n")
            check("quota", [[INTERIM + response(429, b"private body", quota)]],
                  "Left (RateLimited (RateLimit {requestsPerMinute = Just 45, requestsRemaining = Just 0, "
                  "resetEpochSeconds = Just 1700000012}))")
            check("malformed", [[response(body=b"private body")]], "Left MalformedHistoryPage")
            check("exact", [[response(body=EMPTY.ljust(LIMIT))]], "Right 1")
            check("oversized", [[response(body=EMPTY.ljust(LIMIT + 1))]], "Left HistoryBodyTooLarge")
            check("compressed", [[response(body=gzip.compress(EMPTY.ljust(LIMIT + 1)),
                                           headers=b"Content-Encoding: gzip\r\n")]], "Left HistoryBodyTooLarge")
            check("gzip-exact", [[compressed(gzip.compress(EMPTY.ljust(LIMIT)))]], "Right 1")
            # A stored gzip stream adds framing bytes even though the decoded page fits.
            check("wire-limit", [[compressed(gzip.compress(EMPTY.ljust(LIMIT), compresslevel=0))]],
                  "Left HistoryBodyTooLarge")
            partial = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial"
            check("cancel", [[partial], [response()]], "Nothing", "Right 1")
            check("timeout", [[partial]], "Left HistoryTimeout")


if __name__ == "__main__":
    main()
