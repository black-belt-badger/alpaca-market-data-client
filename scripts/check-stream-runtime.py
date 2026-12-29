"""Link an external consumer twice and exercise the real TLS close path on Linux."""

import base64
import calendar
import hashlib
import itertools
import json
from pathlib import Path
import shutil
import socket
import ssl
import struct
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
HOST = "stream.data.alpaca.markets"
STACK = ["stack", "--stack-yaml", ROOT / "stack.yaml", "--lock-file", "error-on-write"]
MARKETS = {
    "stock": ("/v2/iex", "AAPL"),
    "crypto": ("/v1beta3/crypto/us", "BTC/USD"),
    "test": ("/v2/test", "FAKEPACA"),
}


def build(work, mode, source="Main"):
    sources = ROOT / "test" / "runtime"
    # GHC may put C objects next to the input file.
    shutil.copy(sources / "loopback.c", work)
    flags = ["-threaded"] if mode == "threaded" else []
    exe = work / (source + "-" + mode)
    deps = ["-package", "containers", "-package", "text", "-package", "time"] if source == "Market" else []
    subprocess.run(STACK + [
        "exec", "--", "ghc", "-Wall", "-Werror", "-i", "-static", "-hide-all-packages",
        "-package", "base", "-package", "alpaca-market-data-api",
        "-package", "alpaca-market-data-client", *deps, "-outputdir", work / (source + "-obj"),
        *flags, sources / (source + ".hs"), work / "loopback.c",
        "-optl-Wl,--wrap=getaddrinfo,--wrap=socket,--wrap=connect", "-o", exe,
    ], cwd=ROOT, check=True)
    return exe


def server(work):
    cert = work / "cert.pem"
    key = work / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=" + HOST, "-addext", "subjectAltName=DNS:" + HOST,
        "-keyout", key, "-out", cert,
    ], check=True, stderr=subprocess.PIPE)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    key.unlink()
    return ctx, cert


def upgrade(s, path, content_type=b"application/json"):
    request = b""
    while not request.endswith(b"\r\n\r\n"):
        chunk = s.recv(4096)
        if not chunk or len(request) > 16384:
            raise ValueError("incomplete or oversized upgrade")
        request += chunk
    start, *lines = request.strip().split(b"\r\n")
    assert start == f"GET {path} HTTP/1.1".encode(), start
    headers = dict(line.split(b": ", 1) for line in lines)
    assert headers[b"Host"] == HOST.encode()
    assert headers[b"Content-Type"] == content_type
    accept = base64.b64encode(hashlib.sha1(headers[b"Sec-WebSocket-Key"] +
                                          b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
    s.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
              b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")


def read_frame(s):
    def read(n):
        buf = b""
        while len(buf) < n:
            chunk = s.recv(n - len(buf))
            if not chunk:
                raise EOFError("short command")
            buf += chunk
        return buf

    kind, length = read(2)
    assert length & 128
    size = length & 127
    if size == 126:
        size = int.from_bytes(read(2), "big")
    elif size == 127:
        size = int.from_bytes(read(8), "big")
    assert size <= 1024 * 1024
    mask = read(4)
    return kind, bytes(b ^ mask[i % 4] for i, b in enumerate(read(size)))


def command(s):
    kind, payload = read_frame(s)
    assert kind == 0x81
    return json.loads(payload)


def send(s, *events):
    write_frame(s, 0x81, json.dumps(events, separators=(",", ":")).encode())


def write_frame(s, kind, payload):
    size = len(payload)
    prefix = bytes([size]) if size < 126 else b"\x7e" + size.to_bytes(2, "big")
    s.sendall(bytes([kind]) + prefix + payload)


def session(s, market, scenario):
    path, symbol = MARKETS[market]
    upgrade(s, path)
    send(s, {"T": "success", "msg": "connected"})
    assert command(s) == {"action": "auth", "key": "synthetic", "secret": "synthetic"}
    send(s, {"T": "success", "msg": "authenticated"})
    assert command(s) == {"action": "subscribe", "bars": [symbol]}
    send(s, {"T": "subscription", "bars": [symbol]})
    if scenario in ("bar", "silent"):
        bar = {"T": "b", "S": symbol, "o": 3, "h": 5, "l": 2, "c": 4,
               "v": 0.125 if market == "crypto" else 7, "t": "2026-03-02T15:00:00Z"}
        send(s, bar, bar)  # Stop must discard the rest of the batch.
    # The client must initiate a normal WebSocket Close on Stop. A peer
    # that never answers must not prevent release or cause a retry.
    if scenario != "throw":
        assert read_frame(s) == (0x88, b"\x03\xe8")  # code 1000
        if scenario == "silent":
            s.settimeout(4)
        else:
            s.sendall(b"\x88\x02\x03\xe8")
    confirm_closed(s)


def confirm_closed(s):
    # With ragged EOF suppression disabled only close_notify gives a clean
    # TLS EOF. Then require TCP EOF before allowing main to exit.
    assert s.recv(1) == b""
    with socket.socket(fileno=s.detach()) as raw:
        raw.settimeout(5)
        assert raw.recv(1) == b""


def check_peer(exe, ctx, cert, market, scenario, expected):
    def handle(tls):
        assert scenario != "untrusted", "accepted an untrusted certificate"
        session(tls, market, scenario)

    check_connections(exe, ctx, cert, market, scenario, [handle], ["threaded", *expected])


def check_connections(exe, ctx, cert, market, scenario, peers, expected, *, raw_peer=None):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(10)
        env = {"PEER_PORT": str(listener.getsockname()[1]), "SSL_CERT_FILE": str(cert)}
        with subprocess.Popen([exe, market, scenario], env=env, text=True, cwd=exe.parent,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as proc:
            try:
                for handle in peers:
                    sock, _ = listener.accept()
                    with sock:
                        sock.settimeout(20)
                        if handle is None:
                            raw_peer(sock)
                            continue
                        try:
                            with ctx.wrap_socket(sock, server_side=True, suppress_ragged_eofs=False) as tls:
                                handle(tls)
                        except ssl.SSLError as error:
                            if scenario != "untrusted" or error.reason != "TLSV1_ALERT_UNKNOWN_CA":
                                raise
                assert proc.poll() is None, "consumer exited before peer confirmation"
                out, err = proc.communicate("closed\n", timeout=10)
            finally:
                if proc.poll() is None:
                    proc.kill()
            assert proc.returncode == 0, (proc.returncode, out, err)
            assert out.splitlines() == expected, out
            assert err.splitlines() == ["resolve", "socket", "connect"] * len(peers), err
            print(f"PASS threaded {market} {scenario}, {len(peers)} connection(s), {expected[-1]}")


STAMP = "2026-03-02T15:00:00.123456789Z"
TYPED_MARKETS = {
    "iex": ("/v2/iex", "AAPL"),
    "delayed": ("/v2/delayed_sip", "AAPL"),
    "overnight": ("/v1beta1/overnight", "AAPL"),
    "us": ("/v1beta3/crypto/us", "BTC/USD"),
    "us-1": ("/v1beta3/crypto/us-1", "BTC/USD"),
    "eu-1": ("/v1beta3/crypto/eu-1", "BTC/USD"),
    "test": ("/v2/test", "FAKEPACA"),
    "options": ("/v1beta1/indicative", "OPT"),
    "news": ("/v1beta1/news", "AAPL"),
    "kalshi": ("/v1/event_contracts/kalshi", "Case-2.A"),
}


def pack_fixture(value):
    """Encode the small MessagePack subset used by this synthetic peer."""
    if isinstance(value, bytes):  # Already encoded timestamp extension.
        return value
    if isinstance(value, str):
        data = value.encode()
        assert len(data) < 32
        return bytes([0xa0 + len(data)]) + data
    if isinstance(value, int):
        assert 0 <= value <= 65535
        return bytes([value]) if value < 128 else b"\xcd" + struct.pack(">H", value)
    if isinstance(value, float):
        return b"\xcb" + struct.pack(">d", value)
    if isinstance(value, (tuple, list)):
        assert len(value) < 16
        return bytes([0x90 + len(value)]) + b"".join(map(pack_fixture, value))
    assert isinstance(value, dict) and len(value) < 16
    return bytes([0x80 + len(value)]) + b"".join(
        pack_fixture(key) + pack_fixture(field) for key, field in value.items()
    )


def send_options(s, *events):
    write_frame(s, 0x82, pack_fixture(events))


def expect_option_command(s, **fields):
    kind, payload = read_frame(s)
    assert kind == 0x82
    # Map key ordering is irrelevant to the command.
    assert any(payload == pack_fixture(dict(pairs)) for pairs in itertools.permutations(fields.items()))


def options_connect(s, error=None):
    upgrade(s, TYPED_MARKETS["options"][0], b"application/msgpack")
    send_options(s, {"T": "success", "msg": "connected"})
    expect_option_command(s, action="auth", key="synthetic", secret="synthetic")
    if error is None:
        send_options(s, {"T": "success", "msg": "authenticated"})
    else:
        send_options(s, {"T": "error", "code": error, "msg": "private synthetic detail"})


def typed_connect(s, market, error=None):
    upgrade(s, TYPED_MARKETS[market][0])
    if error == 406:
        refusal(s, error)
        return
    send(s, {"T": "success", "msg": "connected"})
    assert command(s) == {"action": "auth", "key": "synthetic", "secret": "synthetic"}
    if error == 402:
        refusal(s, error)
        return
    send(s, {"T": "success", "msg": "authenticated"})


def expect_delta(s, action, **channels):
    assert command(s) == {"action": action, **channels}


def ack(s, **channels):
    send(s, {"T": "subscription", **channels})


def refusal(s, code):
    send(s, {"T": "error", "code": code, "msg": "synthetic detail must remain private"})


def stop_and_confirm(s):
    assert read_frame(s) == (0x88, b"\x03\xe8")
    s.sendall(b"\x88\x02\x03\xe8")
    confirm_closed(s)


def trade(symbol, size):
    return {"T": "t", "S": symbol, "t": STAMP, "i": 71, "p": 3.125, "s": size}


def fragmented(s, kind, payload):
    mid = len(payload) // 2
    write_frame(s, kind, payload[:mid])
    write_frame(s, 0x89, b"ping")
    write_frame(s, 0x80, payload[mid:])
    assert read_frame(s) == (0x8a, b"ping")


def extended_matrix(market):
    _, symbol = TYPED_MARKETS[market]
    selection = {"trades": [symbol], "quotes": [symbol]}
    if market == "options":
        seconds = calendar.timegm((2026, 3, 2, 15, 0, 0))
        nanos = 123456789
        time64 = b"\xd7\xff" + struct.pack(">Q", nanos << 34 | seconds)
        time96 = b"\xc7\x0c\xff" + struct.pack(">Iq", nanos, seconds)
        time32 = b"\xd6\xff" + struct.pack(">I", seconds)
        tick = {"T": "t", "S": symbol, "t": time64, "p": 3.125, "s": 2, "x": "X", "c": "A"}
        quote = {"T": "q", "S": symbol, "bx": "X", "bp": 3, "bs": 2,
                 "ax": "X", "ap": 4, "as": 5, "c": "A"}
        events = [tick, *({**quote, "t": stamp} for stamp in (STAMP, time96, time32))]
        expected = ["option-trade", "option-quote", "option-quote", "option-whole-second"]
    elif market == "news":
        selection = {"news": [symbol]}
        story = {"T": "n", "id": 42, "headline": "Synthetic", "source": "test",
                 "symbols": ["MSFT", symbol], "content": "", "created_at": STAMP, "updated_at": STAMP}
        events = [story, {**story, "updated_at": "2026-03-02T15:00:01.123456789Z",
                          "content": "<p>Synthetic</p>"}]
        expected = ["news", "revision"]
    else:
        common = {"S": symbol, "x": "kalshi", "t": STAMP}
        tick = {"T": "t", **common, "p": 0.735, "s": 0.625, "tks": "no"}
        quote = {"T": "q", **common, "ybp": 0, "ybs": 0, "yap": 0.735, "yas": 2.625,
                 "nbp": 0.265, "nbs": 2.625, "nap": 0.28, "nas": 1.125}
        events = [tick, quote, {**tick, "S": symbol.upper()}]
        expected = ["kalshi-trade", "kalshi-quote", "unsolicited"]

    def peer(s):
        # A final payload after the unknown event must not reach the callback.
        batch = [*events, {"T": "new", "extra": 9}, events[0]]
        if market == "options":
            options_connect(s)
            expect_option_command(s, action="subscribe", **selection)
            send_options(s, events[0])
            send_options(s, {"T": "subscription", **selection})
            fragmented(s, 0x02, pack_fixture(batch))
        else:
            typed_connect(s, market)
            expect_delta(s, "subscribe", **selection)
            send(s, events[0])
            ack(s, **selection)
            fragmented(s, 0x01, json.dumps(batch).encode())
        stop_and_confirm(s)

    return peer, ["auth", "unsolicited", "ack", *expected, "future", "Right ()"]


def matrix(market):
    if market in {"options", "news", "kalshi"}:
        return extended_matrix(market)
    _, symbol = TYPED_MARKETS[market]
    crypto = market in {"us", "us-1", "eu-1"}
    size = 0.125 if crypto else 2
    bar = {"S": symbol, "t": STAMP, "o": 3, "h": 5, "l": 2, "c": 4,
           "v": 0.125 if crypto else 7, "n": 0 if crypto else 2}
    common = {"S": symbol, "t": STAMP}
    channels = ["trades", "quotes", "bars"]
    expected = ["crypto-trade", "crypto-quote"] if crypto else ["stock-trade", "stock-quote"]
    events = [trade(symbol, size), {"T": "q", **common, "bp": 3, "ap": 4, "bs": size, "as": 2},
              {"T": "b", **bar}]
    expected += ["minute"]
    if market != "test":
        channels += ["dailyBars", "updatedBars"]
        events += [{"T": "d", **bar}, {"T": "u", **bar}]
        expected += ["daily", "updated"]
    if crypto:
        channels += ["orderbooks"]
        events += [{"T": "o", **common, "b": [{"p": 3, "s": 0.125}, {"p": 2, "s": 0.25}],
                    "a": [], "r": True},
                   {"T": "o", **common, "b": [{"p": 3, "s": 0}, {"p": 2, "s": 0.5}], "a": []}]
        expected += ["reset", "delta"]
    else:
        if market != "test":
            channels += ["statuses", "lulds", "imbalances"]
            events += [{"T": "s", **common, "sc": "H"}, {"T": "l", **common, "u": 5, "d": 3, "i": "A"},
                       {"T": "i", **common, "p": 3.125, "z": "A"}]
            expected += ["status", "luld", "imbalance"]
        events += [{"T": "c", **common, "oi": 71, "op": 3, "os": 2, "oc": [],
                    "ci": 72, "cp": 4, "cs": 2, "cc": []},
                   *({"T": "x", **common, "i": 72, "p": 4, "s": 2, "a": act} for act in ("C", "E"))]
        expected += ["correction", "cancel", "trade-error"]

    def peer(s):
        typed_connect(s, market)
        selections = {channel: [symbol] for channel in channels}
        expect_delta(s, "subscribe", **selections)
        send(s, events[0])
        automatic = {} if crypto else {"corrections": [symbol], "cancelErrors": [symbol]}
        ack(s, **selections, **automatic)
        # Split one text message across fragments, with an intervening ping.
        # The last trade follows the callback's Stop on the unknown event.
        payload = json.dumps([*events, {"T": "new", "extra": 9}, events[0]]).encode()
        fragmented(s, 0x01, payload)
        stop_and_confirm(s)

    return peer, ["auth", "unsolicited", "ack", *expected, "future", "Right ()"]


def update_peer(s):
    typed_connect(s, "iex")
    expect_delta(s, "subscribe", bars=["AAPL"], trades=["AAPL"])
    ack(s, bars=["AAPL"], trades=["AAPL"])
    expect_delta(s, "unsubscribe", trades=["AAPL"])
    send(s, trade("AAPL", 2))
    ack(s, bars=["AAPL"])
    expect_delta(s, "subscribe", trades=["MSFT"])
    refusal(s, 405)
    expect_delta(s, "subscribe", trades=["NVDA"])
    ack(s, bars=["AAPL"], trades=["NVDA"], corrections=["NVDA"])
    refusal(s, 407)
    confirm_closed(s)


def restored_peer(s):
    typed_connect(s, "iex")
    expect_delta(s, "subscribe", bars=["AAPL"], trades=["NVDA"])
    ack(s, bars=["AAPL"], trades=["NVDA"])
    stop_and_confirm(s)


def cancel_peer(s, *, stop):
    typed_connect(s, "iex")
    expect_delta(s, "subscribe", bars=["AAPL"])
    ack(s, bars=["AAPL"])
    if stop:
        stop_and_confirm(s)
    else:
        confirm_closed(s)


def tls13_server_hello(ctx, client_hello):
    # Generate a valid TLS 1.3 ServerHello for this client's key share.
    # Discard the rest of the server flight so the client waits for the
    # next handshake message when it encounters the interruption.
    incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
    previous_minimum = ctx.minimum_version
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    try:
        peer = ctx.wrap_bio(incoming, outgoing, server_side=True)
        incoming.write(client_hello)
        try:
            peer.do_handshake()
        except ssl.SSLWantReadError:
            pass
        flight = outgoing.read()
    finally:
        ctx.minimum_version = previous_minimum
    assert flight.startswith(b"\x16\x03\x03"), flight[:5]
    end = 5 + int.from_bytes(flight[3:5], "big")
    assert flight[5] == 0x02 and end < len(flight)
    return flight[:end]


def interrupt_tls_handshake(sock, ctx, cut):
    # Read the ClientHello before sending a response or resetting TCP.
    with sock.makefile("rb") as client:
        header = client.read(5)
        assert len(header) == 5 and header[0] == 0x16, header
        size = int.from_bytes(header[3:], "big")
        hello = client.read(size)
        assert len(hello) == size and hello.startswith(b"\x01"), hello[:1]
    if cut == "reset":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        return
    if cut.startswith("server-hello-"):
        sock.sendall(tls13_server_hello(ctx, header + hello))
        cut = cut.removeprefix("server-hello-")
    response = {
        "eof": b"",
        "header": b"\x16\x03\x03",
        "body": b"\x16\x03\x03\x00\x20\x02\x00\x00",
        "alert": b"\x15\x03\x03\x00\x02\x02\x28",  # fatal handshake_failure
    }[cut]
    sock.sendall(response)
    sock.shutdown(socket.SHUT_WR)


def drop_peer(s, *, restored, cut=None):
    typed_connect(s, "iex")
    if restored:
        expect_delta(s, "subscribe", bars=["MSFT"])
        ack(s, bars=["MSFT"])
        stop_and_confirm(s)
    else:
        expect_delta(s, "subscribe", bars=["AAPL"])
        ack(s, bars=["AAPL"])
        expect_delta(s, "unsubscribe", bars=["AAPL"])
        if cut == "frame":
            # A complete TLS record with only the start of a WebSocket frame.
            s.sendall(b"\x81\x1c[")
        if cut == "record":
            # Announce a TLS application record, then cut it short at TCP EOF.
            with socket.socket(fileno=s.detach()) as raw:
                raw.sendall(b"\x17\x03\x03\x00\x14\x00")
                raw.shutdown(socket.SHUT_WR)
            return
        s.shutdown(socket.SHUT_WR)


def fail_peer(s, scenario):
    if scenario == "auth-timeout":
        upgrade(s, TYPED_MARKETS["iex"][0])
        confirm_closed(s)
        return
    code = {"key": 402, "connections": 406, "entitlement": 409}.get(scenario)
    typed_connect(s, "iex", code)
    if code not in (402, 406):
        expect_delta(s, "subscribe", bars=["AAPL"])
        if code:
            refusal(s, code)
        elif scenario == "snapshot":
            ack(s, bars=["MSFT"])
        elif scenario == "binary":
            write_frame(s, 0x82, b'[{"T":"subscription","bars":["AAPL"]}]')
        elif scenario == "oversized":
            # The announced length alone exceeds the frame cap.
            s.sendall(b"\x81\x7f" + (1024 * 1024 + 1).to_bytes(8, "big"))
        else:
            assert scenario == "ack-timeout"
    confirm_closed(s)


def option_peer(s, scenario):
    options_connect(s, 402 if scenario == "key" else None)
    if scenario == "key":
        confirm_closed(s)
        return
    symbol = TYPED_MARKETS["options"][1]
    selection = {"trades": [symbol], "quotes": ["OPT-NEXT" if scenario == "restored" else symbol]}
    expect_option_command(s, action="subscribe", **selection)
    if scenario == "entitlement":
        send_options(s, {"T": "error", "code": 409, "msg": "private provider detail"})
    elif scenario == "snapshot":
        send_options(s, {"T": "subscription", "quotes": [symbol]})
    elif scenario == "text":
        send(s, {"T": "subscription", **selection})
    elif scenario == "malformed":
        write_frame(s, 0x82, b"\x91\x81\xa1T")  # Truncated map value.
    elif scenario == "oversized":
        s.sendall(b"\x82\x7f" + (1024 * 1024 + 1).to_bytes(8, "big"))
    else:
        send_options(s, {"T": "subscription", **selection})
        if scenario == "drop":
            expect_option_command(s, action="unsubscribe", quotes=[symbol])
            s.shutdown(socket.SHUT_WR)
            return
        if scenario == "slow":
            expect_option_command(s, action="unsubscribe", quotes=[symbol])
            send_options(s, {"T": "error", "code": 407, "msg": "private slow-reader detail"})
        if scenario in ("restored", "stop"):
            stop_and_confirm(s)
            return
    confirm_closed(s)


def main():
    if not __debug__:
        raise RuntimeError("run without Python optimization to enable assertions")
    subprocess.run(STACK + ["build", "alpaca-market-data-client:lib", "--ghc-options=-Werror"],
                   cwd=ROOT, check=True)
    with tempfile.TemporaryDirectory(dir=ROOT / ".stack-work") as tmp:
        work = Path(tmp)
        for mode in ("default", "threaded"):
            exe = build(work, mode)
            result = subprocess.run([exe], cwd=work, env={}, capture_output=True, text=True, timeout=10)
            assert result.returncode == 0 and not result.stderr, result
            assert result.stdout.splitlines() == [
                mode, "Subscribed", "Right ()", "Subscribed", "bar", "Right ()",
            ], result
            print(f"PASS {mode} validation, runtime and replay, no network entry")
        ctx, cert = server(work)
        empty = work / "empty.pem"
        empty.touch()
        check_peer(exe, ctx, empty, "stock", "untrusted", ["Left StreamHandshakeFailed"])
        check_peer(exe, ctx, cert, "stock", "ack", ["Subscribed", "Right ()"])
        check_peer(exe, ctx, cert, "stock", "silent", ["Subscribed", "bar", "Right ()"])
        check_peer(exe, ctx, cert, "stock", "throw", ["Subscribed", "listener exception"])
        for market in MARKETS:
            check_peer(exe, ctx, cert, market, "bar", ["Subscribed", "bar", "Right ()"])
        for mode in ("default", "threaded"):
            exe = build(work, mode, "Market")
            result = subprocess.run([exe], cwd=work, env={}, capture_output=True, text=True, timeout=10)
            assert (result.returncode, result.stdout, result.stderr) == (0, "Right ()\nRight ()\n", ""), result
            print(f"PASS {mode} typed validation, runtime and replay, no network entry")

        for market in TYPED_MARKETS:
            peer, expected = matrix(market)
            check_connections(exe, ctx, cert, market, "matrix", [peer], expected)
        for scenario in ("drop", "slow"):
            check_connections(exe, ctx, cert, "options", "options-reconnect",
                              [lambda s: option_peer(s, scenario), lambda s: option_peer(s, "restored")],
                              ["auth", "ack-old", "gap", "auth", "ack-restored", "Right ()"])
        check_connections(exe, ctx, cert, "options", "cancel",
                          [lambda s: option_peer(s, "cancel"), lambda s: option_peer(s, "stop")],
                          ["cancelled and released", "Right ()"])
        for scenario, failure in {
            "key": "(StreamRejected InvalidCredentials)",
            "entitlement": "(StreamRejected InsufficientEntitlement)",
            "snapshot": "SubscriptionMismatch",
            "text": "InvalidStreamFrame",
            "malformed": "InvalidStreamFrame",
            "oversized": "InvalidStreamFrame",
        }.items():
            check_connections(exe, ctx, cert, "options", scenario, [lambda s: option_peer(s, scenario)],
                              ["Left " + failure])
        check_connections(exe, ctx, cert, "iex", "update", [update_peer, restored_peer],
                          ["auth", "ack-old", "old trade", "ack-removal", "limit",
                           "ack-new", "gap", "auth", "ack-restored", "Right ()"])
        check_connections(exe, ctx, cert, "iex", "cancel",
                          [lambda s: cancel_peer(s, stop=False), lambda s: cancel_peer(s, stop=True)],
                          ["cancelled and released", "Right ()"])
        for cut in ("boundary", "frame", "record"):
            check_connections(exe, ctx, cert, "iex", "drop-" + cut,
                              [lambda s: drop_peer(s, restored=False, cut=cut),
                               lambda s: drop_peer(s, restored=True)],
                              ["auth", "ack-old", "gap", "auth", "ack-restored", "Right ()"])
        for cut in ("eof", "header", "body", "reset", "alert", "server-hello-eof", "server-hello-alert"):
            peers = [lambda s: drop_peer(s, restored=False), None]
            expected = ["auth", "ack-old", "gap"]
            if cut.endswith("alert"):
                expected += ["Left StreamHandshakeFailed"]
            else:
                peers += [lambda s: drop_peer(s, restored=True)]
                expected += ["gap", "auth", "ack-restored", "Right ()"]
            check_connections(exe, ctx, cert, "iex", "drop-tls-" + cut, peers, expected,
                              raw_peer=lambda s: interrupt_tls_handshake(s, ctx, cut))
        failures = {
            "key": ["Left (StreamRejected InvalidCredentials)"],
            "connections": ["Left (StreamRejected ConnectionLimitExceeded)"],
            "entitlement": ["Left (StreamRejected InsufficientEntitlement)"],
            "snapshot": ["Left SubscriptionMismatch"],
            "binary": ["Left InvalidStreamFrame"],
            "oversized": ["Left InvalidStreamFrame"],
            "auth-timeout": ["gap", "Right ()"],
            "ack-timeout": ["gap", "Right ()"],
        }
        for scenario, expected in failures.items():
            check_connections(exe, ctx, cert, "iex", scenario, [lambda s: fail_peer(s, scenario)], expected)


if __name__ == "__main__":
    main()
