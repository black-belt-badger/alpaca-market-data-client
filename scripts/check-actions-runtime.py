"""Independent HTTPS peer for the installed corporate action reader. Synthetic data only."""

import json
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
STACK = ["stack", "--stack-yaml", ROOT / "stack.yaml", "--lock-file", "error-on-write"]
HOST = "stream.data.alpaca.markets"
PATH = "/v1beta1/events/corporate-actions"
STAMP = "2024-02-03T00:00:00.123456789Z"
SINCE = "since=" + STAMP.replace(":", "%3A")
WINDOW = SINCE + "&until=" + STAMP.replace(":", "%3A")
SUFFIX = "_corporateaction_event"
FILTER = "type=redemption" + SUFFIX + "%2Cequity_partial_call" + SUFFIX + "&region=non_us"
INTERIM = (b"HTTP/1.1 102 Processing\r\nX-RateLimit-Remaining: 0\r\n\r\n"
           b"HTTP/1.1 103 Early Hints\r\n\r\n")
MEDIA = b"Content-Type: Text/Event-Stream; charset=UTF-8\r\n"
OPEN = INTERIM + b"HTTP/1.1 200 OK\r\n" + MEDIA
QUOTA = (b"Date: Tue, 14 Nov 2023 22:13:20 GMT\r\nX-RateLimit-Reset: 1700000004\r\n"
         b"X-RateLimit-Remaining: 0\r\n")
SUCCESS = "Right ()"
PROXY = "http://test:CONFIG_MARKER@proxy.invalid:8080"


def build(work, mode):
    sources = ROOT / "test" / "runtime"
    shutil.copy(sources / "loopback.c", work)
    exe = work / mode
    subprocess.run(STACK + [
        "exec", "--", "ghc", "-Wall", "-Werror", "-static", "-rtsopts", "-i", "-hide-all-packages",
        "-package", "base", "-package", "bytestring", "-package", "time", "-package", "text",
        "-package", "alpaca-market-data-api", "-package", "alpaca-market-data-client",
        "-outputdir", work / "obj", *(["-threaded"] if mode == "threaded" else []),
        sources / "Actions.hs", work / "loopback.c",
        "-optl-Wl,--wrap=getaddrinfo,--wrap=socket,--wrap=connect", "-o", exe,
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


def variants():
    asset = dict(symbol="ŁKA", cusip="101")
    new = dict(new_symbol="NEXT", new_cusip="102")
    old = dict(old_symbol="ŁKA", old_cusip="101")
    source = dict(source_symbol="ŁKA", source_cusip="101")
    ex = dict(ex_date="2024-02-08")
    effective = dict(effective_date="2024-02-07")
    split = dict(old_rate="3", new_rate="1.00")
    seller = dict(acquiree_symbol="ŁKA", acquiree_cusip="101")
    merger = dict(**seller, **effective, acquirer_symbol="BUY", acquirer_cusip="102",
                  acquirer_rate="2.000", acquiree_rate="1")
    return {
        "capital_gains_distribution": dict(**asset, **ex, short_term_rate="2.00"),
        "cash_dividend": dict(**asset, **ex, rate="0.05", special=True, foreign=False),
        "cash_merger": dict(**seller, **effective, rate="4.25"),
        "forward_split": dict(**asset, **ex, **split),
        "name_change": dict(**old, **new),
        "equity_partial_call": dict(symbol="ŁKA", price="3.90"),
        "redemption": dict(**asset, rate="2.0000000000000010"),
        "reorganization": dict(**asset, **effective, stock_movements=[
            dict(**asset, new_rate="2", source_rate="3")]),
        "reverse_split": dict(symbol="ŁKA", old_cusip="101", **new, **split, **ex),
        "rights_distribution": dict(**source, **new, **ex, rate="2", payable_date="2024-02-10"),
        "spin_off": dict(**source, **new, **ex, source_rate="3", new_rate="2"),
        "stock_and_cash_merger": dict(**merger, cash_rate="1.01"),
        "stock_dividend": dict(**asset, **ex, rate="1.0"),
        "stock_merger": merger,
        "unit_split": dict(**old, **new, **split, **effective, alternate_symbol="ALT",
                           alternate_cusip="103", alternate_rate="1"),
        "worthless_removal": asset,
    }


def cursor(n):
    return str(n).zfill(26)


def event(n, kind="redemption", region="non_us"):
    return dict(event_id=cursor(n), at=STAMP, region=region, event_type=kind + SUFFIX,
                action={1: "insert", 4: "delete"}.get(n, "update"),
                ca=dict(variants()[kind], id="00000000-0000-4000-8000-000000000001",
                        process_date="2024-02-02"))


def line(row):
    return f"{int(row['event_id'])} {row['event_type']} {row['action'].title()}"


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def record(value):
    return b"data: " + encode(value) + b"\n\n"


def response(body, headers=b"", status=200, media=MEDIA):
    return (INTERIM + f"HTTP/1.1 {status} Test\r\nContent-Length: {len(body)}\r\n".encode()
            + media + headers + b"\r\n" + body)


def chunked(body):
    # Split inside BOM, CRLF and a multibyte symbol. Each fragment is a
    # separate HTTP chunk and TLS write. Hspec also tests every byte split.
    i = body.index("Ł".encode()) + 1
    cuts = [0, 1, 2, body.index(b"\r") + 1, i, i+1, len(body)]
    pieces = [body[a:b] for a, b in zip(cuts, cuts[1:])]
    return [OPEN + b"Transfer-Encoding: chunked\r\n\r\n",
            *(b"%x;test=1\r\n" % len(p) + p + b"\r\n" for p in pieces),
            b'0 ;last; label = "a; b"\r', b"\nX-End: yes\r\n\r", b"\n"]


def request(peer, query, last):
    data = b""
    while not data.endswith(b"\r\n\r\n"):
        block = peer.recv(4096)
        assert block and len(data) < 16384, "invalid header section"
        data += block
    start, *fields = data.strip().split(b"\r\n")
    target = PATH + ("?" + query if query else "")
    assert start == f"GET {target} HTTP/1.1".encode(), "unexpected target"
    headers = dict(field.split(b": ", 1) for field in fields)
    assert len({key.lower() for key in headers}) == len(fields)
    assert headers[b"Host"] == HOST.encode()
    assert headers[b"Accept"] == b"text/event-stream"
    assert headers[b"Accept-Encoding"] == b"identity"
    assert headers.get(b"Content-Length", b"0") == b"0"
    assert not {b"transfer-encoding", b"authorization"} & {k.lower() for k in headers}
    assert headers[b"APCA-API-KEY-ID"] == b"test-id"
    assert headers[b"APCA-API-SECRET-KEY"] == b"test-secret"
    assert data.count(b"test-id") == data.count(b"test-secret") == 1
    assert headers.get(b"Last-Event-Id") == (cursor(last).encode() if last else None)


def bad_proxy(exe, mode):
    failure = "ActionTransportError" if mode == "threaded" else "ActionRequiresThreadedRuntime"
    expected = ["ActionResult <redacted> Left " + reason for reason in
                ("InvalidActionRequest", failure, failure)]
    for scenario in ("bad-proxy", "bad-proxy-budget"):
        for name, value in (("HTTPS_PROXY", PROXY.replace("http:", "https:")),
                            ("https_proxy", PROXY + "/path"),
                            ("http_proxy", PROXY.replace("8080", "badport"))):
            # With no PEER_PORT the linker wrappers also fail on any network entry.
            result = subprocess.run([exe, scenario], cwd=exe.parent, env={name: value},
                                    capture_output=True, text=True, timeout=2)
            assert result.returncode == 0 and not result.stderr, (mode, scenario, name)
            assert result.stdout.splitlines() == expected, (mode, scenario, name)
            print("PASS", mode, scenario, name, "redacted without network entry", flush=True)


def run(exe, ctx, cert, scenario, attempts, expected, minimum=0):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(8)
        env = {"PEER_PORT": str(listener.getsockname()[1]), "SSL_CERT_FILE": str(cert)}
        if scenario in ("proxy", "proxy-budget"):
            env.update(HTTPS_PROXY=PROXY, NO_PROXY=HOST)
        with subprocess.Popen([exe, scenario], env=env, cwd=exe.parent, text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
            try:
                previous = None
                for query, last, reply in attempts:
                    sock, _ = listener.accept()
                    with sock:
                        sock.settimeout(20)
                        try:
                            with ctx.wrap_socket(sock, server_side=True, suppress_ragged_eofs=False) as peer:
                                assert scenario != "untrusted", "accepted an untrusted certificate"
                                request(peer, query, last)
                                now = time.monotonic()
                                if previous is not None:
                                    assert now - previous >= minimum, "unpaced opening"
                                previous = now
                                for block in (reply if isinstance(reply, list) else [reply]):
                                    peer.sendall(block)
                                if scenario == "live" and not last:
                                    # Drop TLS mid-record without close_notify or an HTTP terminator.
                                    continue
                                # Both TLS close_notify and TCP EOF while the consumer is alive.
                                assert peer.recv(1) == b""
                                with socket.socket(fileno=peer.detach()) as raw:
                                    raw.settimeout(5)
                                    assert raw.recv(1) == b""
                                if scenario == "timeout":
                                    assert 14 <= time.monotonic() - now < 19
                        except ssl.SSLError as error:
                            if scenario != "untrusted" or error.reason != "TLSV1_ALERT_UNKNOWN_CA":
                                raise
                assert proc.poll() is None
                out, err = proc.communicate("closed\n", timeout=5)
            finally:
                if proc.poll() is None:
                    proc.kill()
            assert proc.returncode == 0, (scenario, proc.returncode, out, err)
            assert out.splitlines() == expected, (scenario, out, expected)
            assert err.splitlines() == ["resolve", "socket", "connect"] * len(attempts), err
            print("PASS", scenario, len(attempts), "connection(s)", flush=True)


def exercise(exe, ctx, cert, empty):
    def check(name, reply, *expected, query="", last=None):
        run(exe, ctx, empty if name == "untrusted" else cert, name, [(query, last, reply)], list(expected))

    rows = [event(i, kind) for i, kind in enumerate(variants(), 1)]
    assert len(rows) == 16
    body = (b"\xef\xbb\xbf: beat\r\nid: transport\rretry: 1\n\nevent: change\r\ndata:[\rdata:"
            + b",\r\ndata: ".join(map(encode, rows)) + b"\ndata:]\r\n\r\n")
    types = "%2C".join(row["event_type"] for row in rows)
    check("variants", chunked(body + b"event: footer\r\n"), "opened", *map(line, rows), "16 " + SUCCESS,
          query="type=" + types + "&region=all&" + WINDOW)
    a, b, c, d = [event(n) for n in range(1, 5)]
    body = record(a)
    for name, field, end in (
        ("chunk-end", b"Transfer-Encoding:\tChunked \t", b"0x"),
        ("chunk-space", b"Transfer-Encoding : chunked", b"0x"),
        ("chunk-overflow", b"Transfer-Encoding: chunked", b"10000000000000000"),
        ("chunk-extension", b"Transfer-Encoding: chunked", b"0;="),
        ("chunk-trailer", b"Transfer-Encoding: chunked", b"0\r\nunfinished"),
    ):
        wire = OPEN + field + b"\r\n\r\n%x\r\n" % len(body) + body + b"\r\n" + end + b"\r\n\r\n"
        check(name, wire, "opened", line(a), "gap ActionTruncated 1", "1 Left ActionTruncated",
              query=FILTER + "&" + WINDOW)
    # SSE permits lone CR or LF. The enclosing HTTP chunks require CRLF.
    prefix = OPEN + b"Transfer-Encoding: chunked\r\n\r\n"
    data = b"%x\r\n" % len(body) + body + b"\r\n"
    for name, chunks, delivered in (
        ("chunk-size-lf", b"%x\n" % len(body) + body + b"\r\n0\r\n\r\n", False),
        ("chunk-data-lf", data[:-2] + b"\n0\r\n\r\n", False),
        ("chunk-end-lf", data + b"0\n\n", True),
        ("chunk-zero-lf", data + b"0\n\r\n", True),
        ("chunk-blank-lf", data + b"0\r\n\n", True),
        ("chunk-trailer-lf", data + b"0\r\nX-End: yes\n\r\n", True),
        ("chunk-long", data + b"0;" + b"a" * 4095 + b"\r\n\r\n", True),
    ):
        saved = "1" if delivered else "0"
        check(name, prefix + chunks, "opened", *([line(a)] if delivered else []),
              "gap ActionTruncated " + saved, saved + " Left ActionTruncated", query=FILTER + "&" + WINDOW)
    first = record([a, b]) + b"id: unrelated\n" + record(c)[:62]
    repeated = record([b, b, c, d])
    ids = FILTER + "&since_id=" + cursor(3) + "&until_id=" + cursor(4)
    for name, initial, resumed, header in (
        ("time", FILTER + "&" + WINDOW, FILTER + "&" + WINDOW, None),
        ("ids", ids, ids, 1),
        ("since", FILTER + "&" + SINCE, FILTER, None),
        ("live", FILTER, FILTER, None),
    ):
        before = (OPEN + b"\r\n" + first if name == "live" else
                  response(first, b"X-RateLimit-Limit: 15\r\n"))
        run(exe, ctx, cert, name,
            [(initial, header, before), (resumed, None if name == "time" else 2, response(repeated))],
            ["opened", line(a), line(b), "gap ActionTruncated 2", "opened", line(c), line(d), "4 " + SUCCESS],
            minimum=2.95 if name == "live" else 3.95)
    check("saved", response(repeated), "opened", line(c), line(d), "4 " + SUCCESS,
          query=FILTER + "&since_id=" + cursor(1), last=2)
    check("us", OPEN + b"\r\n" + record(event(1, region="us")), "opened", line(a), "1 " + SUCCESS,
          query="region=us")
    check("stop", OPEN + b"\r\n" + record([a, b]), "opened", line(a), "1 " + SUCCESS)
    check("callback", OPEN + b"\r\n" + record([a, b, c]), "opened", line(a), line(b),
          "1 Left ActionCallbackFailed")
    check("quiet", OPEN + b"\r\n", "opened", "0 " + SUCCESS)
    check("cancel", OPEN + b"\r\n" + record(a)[:50], "opened", "cancelled")
    check("slow", OPEN + b"\r\n" + record([a, b]), "opened", line(a), "cancelled")
    check("opening", INTERIM, "cancelled")
    check("backoff", response(b""), "opened", "gap ActionDisconnected 0", "cancelled")
    check("gap-stop", response(b""), "opened", "gap ActionDisconnected 0", "0 " + SUCCESS)
    check("gap", response(record(a)), "opened", line(a), "gap ActionDisconnected 1", "1 Left ActionDisconnected")
    check("cut", response(record(a)[:-1]), "opened", "gap ActionTruncated 0", "0 Left ActionTruncated")
    for code in (301, 400, 401, 403, 500):
        check(str(code), response(b"private", b"Location: https://example.invalid/\r\n", code),
              f"0 Left (ActionStatus {code})")
    for name in ("proxy", "proxy-budget"):
        check(name, response(b"", status=403), "0 Left (ActionStatus 403)")
    throttled = ("", None, response(b"private", QUOTA, 429))
    reason = ("0 Left (ActionRateLimited (RateLimit {requestsPerMinute = Nothing, "
              "requestsRemaining = Just 0, resetEpochSeconds = Just 1700000004}))")
    run(exe, ctx, cert, "quota", [throttled, ("", None, response(b"", status=403))],
        [reason, "0 Left (ActionStatus 403)"], minimum=3.95)
    run(exe, ctx, cert, "waiting", [throttled], [reason, "cancelled"])
    check("untrusted", b"", "0 Left ActionTransportError")
    check("bad-length", OPEN + b"Content-Length: nope\r\n\r\n", "0 Left ActionTransportError")
    check("wrong-type", response(b"private", media=b"Content-Type: text/plain\r\n"), "0 Left ActionContentType")
    check("encoding", response(b"private", b"Content-Encoding: gzip\r\n"), "0 Left ActionEncoding")
    check("unknown", response(record(dict(a, event_type="private"))), "opened", "0 Left ActionMalformedEvent")
    check("bad", response(record([a, dict(b, ca={})])), "opened", "0 Left ActionMalformedEvent")
    check("invalid-utf8", response(b"data:\xff\n\n"), "opened", "0 Left ActionInvalidUTF8")
    check("oversized", OPEN + b"\r\n" + b"x" * 1048577, "opened", "0 Left ActionRecordTooLarge")
    check("timeout", INTERIM, "gap ActionTimedOut 0", "0 Left ActionTimedOut")


def main():
    if not __debug__ or [name for _, name in socket.if_nameindex()] != ["lo"]:
        raise RuntimeError("run in a loopback-only network namespace with assertions enabled")
    subprocess.run(STACK + ["build", "alpaca-market-data-client:lib", "--ghc-options=-Werror"],
                   cwd=ROOT, check=True)
    with tempfile.TemporaryDirectory(dir=ROOT / ".stack-work") as directory:
        work = Path(directory)
        for mode in ("default", "threaded"):
            exe = build(work, mode)
            result = subprocess.run([exe, "+RTS", "-M48m", "-RTS"], cwd=work, env={},
                                    capture_output=True, text=True, timeout=10)
            assert result.returncode == 0 and not result.stderr, result
            assert result.stdout.splitlines() == ["opened", "1 redemption_corporateaction_event Update"]
            print("PASS", mode, "validation and replay without network entry", flush=True)
            bad_proxy(exe, mode)
        ctx, cert = server(work)
        empty = work / "empty.pem"
        empty.touch()
        exercise(exe, ctx, cert, empty)


if __name__ == "__main__":
    main()
