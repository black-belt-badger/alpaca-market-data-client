"""Independent raw targets and invented payloads for all 19 Basic REST operations."""

import gzip
import json

CRYPTO = b"/v1beta3/crypto/us/"
OPTIONS = b"/v1beta1/options/"
PAIRS = b"symbols=SUN%2FUSD%2CICE%2FEUR"
CONTRACT = "SUN260220P00005000"
CONTRACTS = b"symbols=SUN260220P00005000%2CSUN260220C00005000"
WINDOW = b"start=2026-02-03&end=2026-02-03T01%3A00%3A00.123456789Z"
CURSOR = b"&page_token=start%2B%2F%3D%25%26"
NEXT = "more+/=%& π"
NEXT_QUERY = b"&page_token=more%2B%2F%3D%25%26%20%CF%80"
FEED = b"feed=indicative"
SNAP = FEED + b"&updated_since=2026-02-03T01%3A00%3A00.123456789Z&limit=1000" + CURSOR
SMALL_SNAP = FEED + b"&updated_since=2026-02-03&limit=1"
CHAIN = OPTIONS + b"snapshots/A%2F%C5%81%25%3F%23"
FILTERS = (b"&type=put&strike_price_gte=4.25&strike_price_lte=5.5&expiration_date=2026-02-20"
           b"&expiration_date_gte=2026-02-03&expiration_date_lte=2026-03-01&root_symbol=R%26%2F%2B")
NEWS = b"/v1beta1/news"
FLAGS = b"&include_content=true&exclude_contentless=false"
ARTICLES = NEWS + b"?" + WINDOW + b"&symbols=SUN%2CICE&sort=desc&limit=50" + FLAGS + CURSOR
STAMP = "2026-02-03T00:00:00.123456789Z"
BAR = dict(t=STAMP, o=2, h=4, l=1, c=3, v=0.25, n=0, vw=0, extra=5)
TRADE = dict(t=STAMP, i=52, tks="S", p=4, s=0.00012)
QUOTE = {"t": STAMP, "bp": 3, "ap": 4, "bs": 0.3, "as": 0.1}
BOOK = dict(t=STAMP, b=[dict(p=3, s=0.5), dict(p=2, s=0.4)], a=[])
FILL = dict(t=STAMP, x="J", p=2, s=5, c="t")
OFFER = dict(QUOTE, bx="X", ax="J", bs=20, c="q", **{"as": 10})
GREEKS = dict(delta=-0.2, gamma=0.1, theta=-0.01, vega=0.2, rho=0.9)
ARTICLE = dict(id=45, headline="A synthetic report", author="", created_at=STAMP,
               updated_at="2026-02-03T00:00:00.12345678901234Z", summary="",
               content="<p>Sun rises</p>", symbols=["SUN"], source="Lab", url=None,
               images=[dict(size="thumb", url="https://example.invalid/sun.png")])


def without(record, key):
    return {k: v for k, v in record.items() if k != key}


def cases():
    # Operation ID, populated, minimal and minimum-size targets, then
    # populated, empty and malformed 200 responses. No API-generated URLs.
    for name, base, symbols, key, row, bad in [
        ("CryptoBars", CRYPTO, PAIRS, "bars", BAR, without(BAR, "n")),
        ("CryptoQuotes", CRYPTO, PAIRS, "quotes", QUOTE, without(QUOTE, "as")),
        ("CryptoTrades", CRYPTO, PAIRS, "trades", TRADE, dict(TRADE, tks="?")),
        ("optionBars", OPTIONS, CONTRACTS, "bars", dict(BAR, v=7), BAR),
        ("OptionTrades", OPTIONS, CONTRACTS, "trades", FILL, dict(FILL, c=["t"])),
    ]:
        path = base + key.encode() + b"?" + symbols
        frame = b"&timeframe=23Hour" if key == "bars" else b""
        full = path + b"&" + WINDOW + b"&limit=10000&sort=desc" + CURSOR + frame
        small = path + b"&limit=1&sort=asc" + (b"&timeframe=1Min" if frame else b"")
        symbol = "SUN/USD" if base == CRYPTO else CONTRACT
        final = {key: {symbol: [row]}, "next_page_token": None}
        if base == OPTIONS:
            final["currency"] = "USD"
        yield (name, full, path + frame, small, final, {key: {}, "next_page_token": None},
               {key: {symbol: [bad]}, "next_page_token": None})

    for name, key, row, bad in [
        ("CryptoLatestBars", "bars", BAR, without(BAR, "vw")),
        ("CryptoLatestOrderbooks", "orderbooks", BOOK, without(BOOK, "a")),
        ("CryptoLatestQuotes", "quotes", QUOTE, without(QUOTE, "bp")),
        ("CryptoLatestTrades", "trades", dict(TRADE, tks="B"), without(TRADE, "i")),
        ("CryptoSnapshots", "snapshots", dict(latestTrade=TRADE, dailyBar=BAR), dict(dailyBar=None)),
    ]:
        url = CRYPTO + (b"" if key == "snapshots" else b"latest/") + key.encode() + b"?" + PAIRS
        yield name, url, url, None, {key: {"SUN/USD": row}}, {key: {}}, {key: {"SUN/USD": bad}}

    for name, key, row in [("OptionLatestQuotes", "quotes", OFFER), ("OptionLatestTrades", "trades", FILL)]:
        url = OPTIONS + key.encode() + b"/latest?" + CONTRACTS
        yield (name, url + b"&" + FEED, url, None, {key: {CONTRACT: row}}, {key: {}},
               {key: {CONTRACT: without(row, "c")}})

    url = OPTIONS + b"snapshots?" + CONTRACTS
    empty = dict(snapshots={}, next_page_token=None)
    full = dict(latestQuote=OFFER, latestTrade=FILL, greeks=GREEKS, impliedVolatility=0.25)
    yield ("OptionSnapshots", url + b"&" + SNAP, url, url + b"&" + SMALL_SNAP,
           dict(empty, snapshots={CONTRACT: full}), empty, dict(empty, snapshots={CONTRACT: dict(greeks={})}))
    yield ("OptionChain", CHAIN + b"?" + SNAP + FILTERS, CHAIN, CHAIN + b"?" + SMALL_SNAP + b"&type=call",
           dict(empty, snapshots={CONTRACT: {}, "SUN260220C00005000": dict(greeks=GREEKS)}), empty,
           dict(empty, snapshots={CONTRACT: dict(impliedVolatility=None)}))
    conditions = OPTIONS + b"meta/conditions/"
    yield ("OptionMetaConditions", conditions + b"quote", conditions + b"trade", None,
           {"q": "Quote"}, {}, {"q": 1})
    exchanges = OPTIONS + b"meta/exchanges"
    yield "OptionMetaExchanges", exchanges, exchanges, None, {"J": "Jade"}, {}, {"J": None}

    news = dict(news=[], next_page_token=None)
    yield ("News", ARTICLES, NEWS,
           NEWS + b"?symbols=SUN%2CICE&sort=asc&limit=1&include_content=false&exclude_contentless=true",
           dict(news, news=[ARTICLE, dict(ARTICLE, id=46, images=[], content="")]), news,
           dict(news, news=[without(ARTICLE, "content")]))

    stocks = b"/v1beta1/screener/stocks/"
    active = stocks + b"most-actives"
    yield ("MostActives", active + b"?by=trades&top=100", active, active + b"?by=volume&top=1",
           dict(most_actives=[dict(symbol="SUN", volume=31, trade_count=8)], last_updated=STAMP),
           dict(most_actives=[], last_updated=STAMP), dict(most_actives=[]))
    movers = dict(gainers=[], losers=[], market_type="stocks", last_updated=STAMP)
    yield ("Movers", b"/v1beta1/screener/crypto/movers?top=50", stocks + b"movers", stocks + b"movers?top=1",
           dict(movers, market_type="crypto", losers=[dict(symbol="ICE/EUR", price=3, change=-1, percent_change=-25)],
                gainers=[dict(symbol="SUN/USD", price=5, change=1, percent_change=25)]),
           movers, dict(movers, market_type="other"))


def check_basic(check, response, interim, limit, threaded):
    def ok(body):
        return response(body=json.dumps(body).encode())

    def single(name, scenario, url, reply, expected):
        check(scenario, [[reply]], expected, market="Basic/" + name, targets=[url])

    quota = (b"Date: Tue, 14 Nov 2023 22:13:20 GMT\r\nX-RateLimit-Limit: 120\r\n"
             b"X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: 1700000001\r\n")
    throttled = interim + response(429, b"test-secret", quota)
    rate_error = ("Left (RateLimited (RateLimit {requestsPerMinute = Just 120, requestsRemaining = Just 0, "
                  "resetEpochSeconds = Just 1700000001}))")
    seen = set()
    for name, url, minimal, small, final, empty, bad in cases():
        seen.add(name)
        market = "Basic/" + name
        paged = "next_page_token" in empty
        success = "Right [False]" if paged else "Right ()"
        if paged:
            more = ok(dict(empty, next_page_token=NEXT))
            targets = [url, url.replace(CURSOR, NEXT_QUERY)]
            check("filled", [[interim + more, interim + ok(final)]], "Right [True,False]",
                  market=market, targets=targets)
        else:
            single(name, "filled", url, interim + ok(final), success)
        if not threaded:
            continue
        single(name, "minimal", minimal, ok(empty), success)
        if small:
            sample = empty
            if name == "Movers":
                sample = dict(empty, gainers=[dict(symbol="SUN", price=5, change=1, percent_change=25)])
            elif name == "MostActives":
                sample = final
            single(name, "small", small, ok(sample), success)
        if name in ("CryptoBars", "optionBars"):
            for mode, interval in [("minutes", b"59Min"), ("hour", b"1Hour"), ("day", b"1Day"),
                                   ("week", b"1Week"), ("month", b"1Month"), ("year", b"12Month")]:
                single(name, mode, url.replace(b"23Hour", interval), ok(final), success)
        single(name, "malformed", url, ok(bad), "Left MalformedHistoryPage")
        for status in (400, 401, 403, 404, 500):
            single(name, str(status), url, interim + response(status, b"test-secret"),
                   f"Left (HistoryStatus {status})")
        single(name, "quota", url, throttled, rate_error)
        if paged:
            single(name, "cap", url, more, "Right [True]")
            single(name, "cycle", url, ok(dict(empty, next_page_token="start+/=%&")), "Left RepeatedPageToken")
            for invalid in [without(empty, "next_page_token"), dict(empty, next_page_token="")]:
                single(name, "cursor", url, ok(invalid), "Left MalformedHistoryPage")
            check("later", [[more, response(403, b"test-secret")]], "Left (HistoryStatus 403)",
                  market=market, targets=targets)
            if name == "OptionChain":
                check("resume", [[more, ok(final)]], success, market="Basic/Resume", targets=targets)
        if url.startswith(CRYPTO):
            for loc in ("us-1", "eu-1", "us-2", "bs-1"):
                single(name, loc, url.replace(b"/us/", b"/" + loc.encode() + b"/"), ok(final), success)
        if url.startswith(CRYPTO) and paged:
            single(name, "anonymous", url, ok(final), success)
        else:
            check("anonymous", [], "Left MissingHistoryCredentials", market=market)
        if CONTRACTS in url:
            one = b"symbols=" + CONTRACT.encode()
            single(name, "one", url.replace(CONTRACTS, one), ok(final), success)
            hundred = b"symbols=" + b"%2C".join(f"C{i}".encode() for i in range(1, 101))
            single(name, "hundred", url.replace(CONTRACTS, hundred), ok(empty), success)
        if FEED in url:
            single(name, "opra", url.replace(FEED, b"feed=opra"), response(403), "Left (HistoryStatus 403)")
    assert len(seen) == 19
    if not threaded:
        return

    check("invalid", [], 'Left (InvalidHistoryRequest "too many symbols")', market="Basic/Invalid")
    for mode, flags in [
        ("include", b"&include_content=true"), ("exclude", b"&exclude_contentless=false"),
        ("no-include", b"&include_content=false"), ("only-content", b"&exclude_contentless=true"),
        ("both", b"&include_content=true&exclude_contentless=true"),
        ("neither", b"&include_content=false&exclude_contentless=false"),
    ]:
        single("News", mode, ARTICLES.replace(FLAGS, flags), ok(dict(news=[], next_page_token=None)), "Right [False]")
    single("News", "images", ARTICLES, ok(dict(news=[without(ARTICLE, "images")], next_page_token=None)),
           "Left MalformedHistoryPage")
    single("News", "redirect", ARTICLES, response(302, b"", b"Location: https://example.invalid/\r\n"),
           "Left (HistoryStatus 302)")
    check("feedback", [[throttled], [ok({})]], rate_error, "Nothing", "Right ()",
          market="Basic/Budget", targets=[OPTIONS + b"meta/exchanges", b"/v2/stocks/meta/exchanges"])
    partial = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial"
    done = dict(news=[], next_page_token=None)
    check("cancel", [[partial], [ok(done)]], "Nothing", "Right [False]",
          market="Basic/Cancel", targets=[ARTICLES, ARTICLES])
    single("News", "timeout", ARTICLES, partial, "Left HistoryTimeout")
    for size, expected in [(limit, "Right [False]"), (limit + 1, "Left HistoryBodyTooLarge")]:
        body = json.dumps(done).encode().ljust(size)
        single("News", "bounds", ARTICLES, response(body=body), expected)
        single("News", "gzip", ARTICLES, response(body=gzip.compress(body), headers=b"Content-Encoding: gzip\r\n"),
               expected)
