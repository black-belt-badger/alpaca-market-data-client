"""Independent targets and synthetic stock responses for the loopback HTTPS peer."""

import gzip
import json

BASE = b"/v2/stocks/"
SYMBOLS = b"symbols=KI%2FP%2CNEW"
WINDOW = (b"start=2020-03-02&end=2020-03-02T01%3A00%3A00.123456789Z&limit=10000&sort=desc"
          b"&page_token=start%2B%2F%3D%25")
ADJUSTED = b"&timeframe=1Hour&adjustment=split%2Cdividend%2Cspin-off"
NEXT = "more+/=%"
STAMP = "2020-03-02T00:00:00.123456789Z"
BAR = dict(t=STAMP, o=1, h=2, l=0, c=2, v=400, n=2, vw=1.5)
TRADE = dict(t=STAMP, i=23, x="Q", p=2, s=40, c=["@", "I"], z="C", f=" ", u="corrected")
QUOTE = {"t": STAMP, "bx": "Q", "bp": 1, "bs": 20, "ax": "V", "ap": 2, "as": 10,
         "c": ["A", "B"], "z": "C"}
DAY = dict(d="2020-03-02", o=[dict(t=STAMP, x="V", c="O", p=1)], c=[])
SNAPSHOT = dict(latestTrade=TRADE, latestQuote=QUOTE, minuteBar=BAR)


def cases():
    # operation, path, feed, response field, synthetic observation
    for name, path, feed, key, row in [
        ("StockAuctions", b"auctions", b"sip", "auctions", DAY),
        ("StockAuctionSingle", b"KI%2FP/auctions", b"sip", "auctions", DAY),
        ("StockBars", b"bars", b"boats", "bars", BAR),
        ("StockBarSingle", b"KI%2FP/bars", b"iex", "bars", BAR),
        ("StockQuotes", b"quotes", b"iex", "quotes", QUOTE),
        ("StockQuoteSingle", b"KI%2FP/quotes", b"sip", "quotes", QUOTE),
        ("StockTrades", b"trades", b"iex", "trades", TRADE),
        ("StockTradeSingle", b"KI%2FP/trades", b"boats", "trades", TRADE),
    ]:
        single = name.endswith("Single")
        required = [] if single else [SYMBOLS]
        minimal = required + ([b"timeframe=1Hour"] if key == "bars" else [])
        full = b"&".join(required + [WINDOW]) + (ADJUSTED if key == "bars" else b"")
        full += b"&asof=-&feed=" + feed + b"&currency=EUR"
        prefix = {"symbol": "KI/P"} if single else {}
        first = {**prefix, key: [] if single else {}, "next_page_token": NEXT}
        final = {**prefix, key: [row] if single else {"NEW": [row]}, "next_page_token": None,
                 "currency": "EUR"}
        yield name, path, b"&".join(minimal), full, first, final

    for name, path, feed, key, row in [
        ("StockLatestBars", b"bars/latest", b"iex", "bars", BAR),
        ("StockLatestBarSingle", b"KI%2FP/bars/latest", b"iex", "bar", BAR),
        ("StockLatestQuotes", b"quotes/latest", b"delayed_sip", "quotes", QUOTE),
        ("StockLatestQuoteSingle", b"KI%2FP/quotes/latest", b"overnight", "quote", QUOTE),
        ("StockLatestTrades", b"trades/latest", b"overnight", "trades", TRADE),
        ("StockLatestTradeSingle", b"KI%2FP/trades/latest", b"delayed_sip", "trade", TRADE),
        ("StockSnapshots", b"snapshots", b"delayed_sip", None, SNAPSHOT),
        ("StockSnapshotSingle", b"KI%2FP/snapshot", b"iex", None, SNAPSHOT),
    ]:
        single = name.endswith("Single")
        required = b"" if single else SYMBOLS
        full = (b"" if single else SYMBOLS + b"&") + b"feed=" + feed + b"&currency=CAD"
        value = row if single else {"KI/P": row}
        body = {key: value, "currency": "CAD"} if key else value
        if single:
            body = {**body, "symbol": "KI/P", "currency": "CAD"}
        yield name, path, required, full, None, body

    yield "StockMetaConditions", b"meta/conditions/quote", b"tape=A", b"tape=C", None, {"A": "Ask"}
    yield "StockMetaExchanges", b"meta/exchanges", b"", b"feed=iex", None, {"V": "Venue"}


def check_stocks(check, response, interim, limit, threaded):
    def ok(body, headers=b""):
        return response(body=json.dumps(body).encode(), headers=headers)

    def target(path, query):
        return BASE + path + (b"?" + query if query else b"")

    seen = set()
    for name, path, required, full, first, final in cases():
        seen.add(name)
        url = target(path, full)
        urls = [url]
        replies = [interim + ok(final)]
        success = "Right ()" if first is None else "Right 1"
        if first is not None:
            urls.append(url.replace(b"start%2B", b"more%2B"))
            replies.insert(0, interim + ok(first))
        check("filled", [replies], "Right 2" if first else success, market=name, targets=urls)
        if threaded:
            if name == "StockMetaConditions":
                path = b"meta/conditions/trade"
            check("minimal", [[ok(final)]], success, market=name, targets=[target(path, required)])
            check("forbidden", [[interim + response(403, b"test-secret")]],
                  "Left (HistoryStatus 403)", market=name, targets=[url])
            check("malformed", [[ok({"latestTrade": None})]], "Left MalformedHistoryPage",
                  market=name, targets=[url])
    assert len(seen) == 18

    if not threaded:
        return
    venues = BASE + b"meta/exchanges?feed=iex"
    trades = BASE + b"trades?" + SYMBOLS + b"&" + WINDOW + b"&asof=-&feed=iex&currency=EUR"
    next_trades = trades.replace(b"start%2B", b"more%2B")
    more = ok(dict(trades={}, next_page_token=NEXT))
    last = ok(dict(trades={}, next_page_token=None))
    check("cycle", [[more, more]], "Left RepeatedPageToken", market="StockTrades",
          targets=[trades, next_trades])
    check("closing", [[ok(dict(trades={}, next_page_token=NEXT), b"Connection: Close\r\n")], [last]],
          "Right 2", market="StockTrades", targets=[trades, next_trades])
    check("invalid", [], 'Left (InvalidHistoryRequest "auctions require SIP")', market="InvalidAuction")
    check("anonymous", [], "Left MissingHistoryCredentials", market="MissingAuth")
    prefix = BASE + b"trades?" + SYMBOLS + b"&limit=1"
    suffix = b"&asof=2020-03-02&feed=iex"
    partial_page = ok(dict(trades={"NEW": [TRADE]}, next_page_token=NEXT))
    check("cap", [[partial_page, last]], "Right 1", market="Resume",
          targets=[prefix + suffix, prefix + b"&page_token=more%2B%2F%3D%25" + suffix])
    for bad in [dict(trades={}), dict(trades={}, next_page_token="")]:
        check("cursor", [[more, ok(bad)]], "Left MalformedHistoryPage", market="StockTrades",
              targets=[trades, next_trades])
    check("forbidden", [[response(403, b"test-secret")]], "Left (HistoryStatus 403)",
          market="RecentSIP", targets=[BASE + b"trades/latest?" + SYMBOLS + b"&feed=sip&currency=CAD"])
    for status in (302, 400, 401, 404, 500):
        check("status", [[more, response(status, b"test-secret", b"Location: https://example.invalid/\r\n")]],
              f"Left (HistoryStatus {status})", market="StockTrades", targets=[trades, next_trades])
    headers = (b"Date: Tue, 14 Nov 2023 22:13:20 GMT\r\nX-RateLimit-Reset: 1700000001\r\n"
               b"X-RateLimit-Remaining: 0\r\nX-RateLimit-Limit: 120\r\n")
    check("feedback", [[response(429, b"test-secret", headers)], [last]],
          "Left (RateLimited (RateLimit {requestsPerMinute = Just 120, requestsRemaining = Just 0, "
          "resetEpochSeconds = Just 1700000001}))", "Nothing", "Right 1",
          market="SharedBudget", targets=[venues, trades])
    check("concurrent", [[ok({}), ok({})]], "Right ()", "Right ()",
          market="Concurrent", targets=[venues, venues])
    partial = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial"
    check("cancel", [[partial], [ok({})]], "Nothing", "Right ()", market="CancelBody",
          targets=[venues, venues])
    for size, result in [(limit, "Right ()"), (limit + 1, "Left HistoryBodyTooLarge")]:
        body = b"{}".ljust(size)
        for headers, data in [(b"", body), (b"Content-Encoding: gzip\r\n", gzip.compress(body))]:
            check("bounds", [[response(body=data, headers=headers)]], result,
                  market="StockMetaExchanges", targets=[venues])
