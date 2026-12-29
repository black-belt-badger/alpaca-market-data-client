"""Independent TLS targets and synthetic fixtures for the 12 event and action GETs."""

import gzip
import json

BASE = b"/v1/event_contracts/"
SYMBOLS = b"symbols=Case-A%2CZ%2F%C5%81%2B%25%2CMissing"
EXCHANGE = b"&exchange=kalshi"
STAMP = "2031-05-01T00:00:00.123456789Z"
START = b"2031-05-01T00%3A00%3A00.123456789Z"
CURSOR = b"&page_token=initial%2B%2F%3D%25%26"
NEXT = "more+/=%& π"
NEXT_QUERY = b"&page_token=more%2B%2F%3D%25%26%20%CF%80"
CATALOG = b"?exchanges=kalshi&symbols=Case-A%2CZ%2F%C5%81%2B%25&categories=Sky%20%26%20Sea%2C%CF%80"
ACTIONS = b"/v1/corporate-actions"
ACTION_PAGE = b"&limit=1000" + CURSOR + b"&sort=desc"
ID = "00000000-0000-4000-8000-0000000000"
DAY = "2031-05-01"

BAR = dict(t=STAMP, o="0.4", h="0.5", l="0.3", c="0.4500", v="4.125", n=2, vw="0.42")
TRADE = dict(t=STAMP, x="kalshi", p="0.4500", s="1.250", tks="no", extra=True)
QUOTE = dict(t=STAMP, x="kalshi", ybp="0", ybs="0", yap="0.4500", yas="2.125",
             nbp="0.55", nbs="2.125", nap="0.80", nas="3.75")
SNAPSHOT = dict(latestTrade=dict(TRADE, tks="yes"), latestQuote=QUOTE, minuteBar=BAR, dailyBar=BAR, prevDailyBar=BAR)
SERIES = dict(exchange="kalshi", symbol="S", title="Kites", categories=["Sky & Sea"],
              tags=["Hot+Cold", "Mild"], volume="1.250", updated_at=STAMP)
EVENT = dict(exchange="kalshi", symbol="E", title="Wind", updated_at=STAMP)
CONTRACT = dict(EVENT, event_symbol="E", contract_type="binary", status="inactive",
                categories=["Sky & Sea"], tags=["Mild"], can_close_early=False, currency="USD")
CONTRACTS = [dict(CONTRACT, symbol="A"), dict(CONTRACT, symbol="B", status="active", contract_type="multivariate"),
             dict(CONTRACT, symbol="C", status="closed"),
             dict(CONTRACT, symbol="D", status="settled", contract_type="scalar", result="42.5",
                  settlement_ts=STAMP, settlement_value="0.4250")]
EVENTS = [dict(EVENT, series_symbol="S", contracts=CONTRACTS),
          dict(EVENT, symbol="F", contracts=[]), dict(EVENT, symbol="G")]


def action_groups():
    security = dict(symbol="A", cusip="123456789")
    distribution = dict(security, ex_date=DAY, payable_date=DAY)
    merger = dict(acquirer_symbol="A", acquirer_cusip="111222333", acquiree_symbol="B",
                  acquiree_cusip="333222111", effective_date=DAY)
    change = dict(old_symbol="A", old_cusip="123456789", new_symbol="N", new_cusip="987654321")
    issue = dict(source_symbol="A", source_cusip="123456789", new_symbol="N", new_cusip="987654321",
                 ex_date=DAY, payable_date=DAY)
    rows = {
        "capital_gains_distributions": dict(distribution, long_term_rate=1, short_term_rate=2),
        "cash_dividends": dict(distribution, rate=1.25, special=True, foreign=False, sub_type="interest"),
        "cash_mergers": dict(merger, rate=3),
        "forward_splits": dict(distribution, old_rate=1, new_rate=4),
        "name_changes": change,
        "partial_calls": dict(security, lottery_type="supplemental", price=6),
        "redemptions": dict(security, rate=7),
        "reorganizations": dict(security, effective_date=DAY, stock_movements=[
            dict(symbol="N", new_rate=8, source_rate=1), dict(symbol="M", new_rate=9, source_rate=2)]),
        "reverse_splits": dict(change, symbol="A", old_rate=9, new_rate=1, ex_date=DAY),
        "rights_distributions": dict(issue, rate=10, expiration_date=DAY),
        "spin_offs": dict(issue, source_rate=11, new_rate=1),
        "stock_and_cash_mergers": dict(merger, acquirer_rate=1, acquiree_rate=2, cash_rate=12),
        "stock_dividends": dict(distribution, rate=1, additional_rate=13),
        "stock_mergers": dict(merger, acquirer_rate=14, acquiree_rate=1),
        "unit_splits": dict(change, old_rate=1, new_rate=2, alternate_symbol="ALT", alternate_cusip="987123456",
                            alternate_rate=15, effective_date=DAY),
        "worthless_removals": security,
    }
    assert len(rows) == 16
    return {key: [dict(row, id=ID + f"{n:02}", process_date=DAY)]
            for n, (key, row) in enumerate(rows.items(), 1)}


GROUPS = action_groups()
FILTERS = (b"?symbols=A%2CB&cusips=123456789%2CABC%26%2B%2F%25&types="
           + b"%2C".join(key[:-1].encode() for key in GROUPS)
           + b"&region=non_us&start=2031-05-01&end=2031-05-02&data_quality=all")
FULL_ACTIONS = ACTIONS + FILTERS + ACTION_PAGE
ALL_GROUPS = dict(corporate_actions=dict(GROUPS, future_actions=[]), next_page_token=None)
EMPTY_ACTIONS = dict(corporate_actions={}, next_page_token=None)


def cases():
    # Operation ID, full, default and lower-bound targets, populated, empty and bad replies.
    for name, key, row, bad in [
        ("Bars", "bars", BAR, dict(BAR, v=4.125)),
        ("Quotes", "quotes", QUOTE, {k: v for k, v in QUOTE.items() if k != "nas"}),
        ("Trades", "trades", TRADE, dict(TRADE, tks="unknown")),
    ]:
        path = BASE + key.encode() + b"?"
        full = path + SYMBOLS + EXCHANGE + b"&start=" + START
        minimal = path + b"symbols=Case-A" + EXCHANGE + b"&start=" + START
        frame = b"&timeframe=23Hour" if key == "bars" else b""
        small = full + b"&end=" + START + b"&limit=1&sort=asc" + (b"&timeframe=1Min" if frame else b"")
        full += b"&end=2031-05-02T01%3A00%3A00Z&limit=10000" + CURSOR + b"&sort=desc" + frame
        yield ("EventContract" + name, full, minimal + frame, small,
               {key: {"Case-A": [row]}, "next_page_token": None}, {key: {}, "next_page_token": None},
               {key: {"Case-A": [bad]}, "next_page_token": None})
        latest = BASE + b"latest/" + key.encode() + b"?"
        yield ("EventContractLatest" + name, latest + SYMBOLS + EXCHANGE, latest + b"symbols=Case-A" + EXCHANGE,
               None, {key: {"Case-A": row}}, {key: {}}, {key: {"Case-A": bad}})

    path = BASE + b"snapshots?"
    yield ("EventContractSnapshots", path + SYMBOLS + EXCHANGE, path + b"symbols=Case-A" + EXCHANGE, None,
           dict(snapshots={"Case-A": SNAPSHOT, "Z/Ł+%": {}}), dict(snapshots={}),
           dict(snapshots={"Case-A": dict(latestQuote=None)}))
    categories = BASE + b"categories"
    yield ("ListEventContractCategories", categories + b"?exchanges=kalshi", categories, None,
           {"Sky & Sea": ["Hot+Cold", "Mild"]}, {}, {"Sky": [4]})
    for key, selectors, rows, bad in [
        ("series", b"&tags=Hot%2BCold%2CMild", [SERIES], dict(SERIES, volume=1.25)),
        ("events", b"&series_symbols=S%2CS%2F2&has_open_contracts=false&include_contracts=true",
         EVENTS, dict(EVENT, contracts=[dict(CONTRACT, status="invalid")])),
        ("contracts", b"&status=inactive%2Cactive%2Cclosed%2Csettled&event_symbols=E%2CE%2B2&series_symbols=S"
         b"&settlement_ts_after=" + START, CONTRACTS, dict(CONTRACT, contract_type="invalid")),
    ]:
        path = BASE + key.encode()
        yield ("ListEventContract" + key.title(), path + CATALOG + selectors + b"&limit=5000" + CURSOR,
               path, path + b"?limit=1", {key: rows, "next_page_token": None},
               {key: [], "next_page_token": None}, {key: [bad], "next_page_token": None})

    yield ("CorporateActions", FULL_ACTIONS, ACTIONS,
           ACTIONS + b"?region=all&start=2031-05-01&end=2031-05-01&limit=1&sort=asc",
           ALL_GROUPS, EMPTY_ACTIONS, dict(EMPTY_ACTIONS, corporate_actions={"redemptions": {}}))


def check_events(check, response, interim, limit, threaded):
    def ok(body):
        return response(body=json.dumps(body).encode())

    def single(name, scenario, url, reply, expected):
        check(scenario, [[reply]], expected, market="Event/" + name, targets=[url])

    quota = (b"Date: Tue, 14 Nov 2023 22:13:20 GMT\r\nX-RateLimit-Limit: 120\r\n"
             b"X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: 1700000001\r\n")
    throttled = interim + response(429, b"test-secret", quota)
    rate_error = ("Left (RateLimited (RateLimit {requestsPerMinute = Just 120, requestsRemaining = Just 0, "
                  "resetEpochSeconds = Just 1700000001}))")
    malformed = "Left MalformedHistoryPage"
    # Each tuple reports presence of a cursor and a match on the typed fixture fields.
    filled = "Right [(True,False),(False,True)]"
    empty_page = "Right [(False,False)]"
    seen = set()
    for name, url, minimal, small, final, empty, bad in cases():
        seen.add(name)
        market = "Event/" + name
        paged = "next_page_token" in empty
        if paged:
            more = ok(dict(empty, next_page_token=NEXT))
            targets = [url, url.replace(CURSOR, NEXT_QUERY)]
            check("filled", [[interim + more, interim + ok(final)]], filled, market=market, targets=targets)
        else:
            single(name, "filled", url, interim + ok(final), "Right True")
        if not threaded:
            continue
        success = empty_page if paged else "Right False"
        single(name, "minimal", minimal, ok(empty), success)
        if small:
            single(name, "small", small, ok(empty), success)
        if SYMBOLS in url:
            thousand = b"symbols=" + b"%2C".join(f"C{i}".encode() for i in range(1, 1001))
            single(name, "thousand", url.replace(SYMBOLS, thousand), ok(empty), success)
        if name == "EventContractBars":
            for mode, interval in [("minutes", b"59Min"), ("hour", b"1Hour"), ("day", b"1Day"),
                                   ("week", b"1Week"), ("month", b"1Month"), ("year", b"12Month")]:
                single(name, mode, url.replace(b"23Hour", interval), ok(empty), success)
        if name == "ListEventContractEvents":
            other = url.replace(b"has_open_contracts=false&include_contracts=true",
                                b"has_open_contracts=true&include_contracts=false")
            single(name, "open", other, ok(empty), success)
        check("anonymous", [], "Left MissingHistoryCredentials", market=market)
        single(name, "malformed", url, ok(bad), malformed)
        single(name, "missing", url, ok([] if name == "ListEventContractCategories" else {}), malformed)
        single(name, "redirect", url, response(302, b"", b"Location: https://example.invalid/\r\n"),
               "Left (HistoryStatus 302)")
        for status in (201, 400, 401, 403, 404, 500):
            single(name, str(status), url, interim + response(status, b"test-secret"),
                   f"Left (HistoryStatus {status})")
        single(name, "quota", url, throttled, rate_error)
        if paged:
            single(name, "cap", url, more, "Right [(True,False)]")
            single(name, "cycle", url, ok(dict(empty, next_page_token="initial+/=%&")), "Left RepeatedPageToken")
            single(name, "missing-token", url, ok({k: v for k, v in empty.items() if k != "next_page_token"}), malformed)
            single(name, "empty-token", url, ok(dict(empty, next_page_token="")), malformed)
            single(name, "invalid-token", url, ok(dict(empty, next_page_token=7)), malformed)
            check("later", [[more, response(403, b"test-secret")]], "Left (HistoryStatus 403)",
                  market=market, targets=targets)
    assert len(seen) == 12
    if not threaded:
        return

    check("invalid", [], 'Left (InvalidHistoryRequest "too many symbols")', market="Event/Invalid")
    check("dates", [], 'Left (InvalidHistoryRequest "start must not be after end")', market="Event/InvalidDates")
    for key, rows in GROUPS.items():
        bad = dict(GROUPS)
        bad[key] = [dict(rows[0], process_date="2031-02-29")]
        single("CorporateActions", key, FULL_ACTIONS, ok(dict(EMPTY_ACTIONS, corporate_actions=bad)), malformed)
    bad_rate = dict(GROUPS, redemptions=[dict(GROUPS["redemptions"][0], rate="7")])
    single("CorporateActions", "decimal-string", FULL_ACTIONS, ok(dict(EMPTY_ACTIONS, corporate_actions=bad_rate)),
           malformed)
    # Previously processed records can lack an ex-date or CUSIP even under complete.
    dividend = dict(id=ID + "01", process_date=DAY, symbol="A", rate=0.25, special=False, foreign=True)
    incomplete = dict(EMPTY_ACTIONS, corporate_actions=dict(cash_dividends=[
        dividend, dict(dividend, id=ID + "02", symbol="B", cusip="", ex_date=DAY)]))
    ids = ACTIONS + b"?ids=" + (ID + "01%2C" + ID + "02").encode() + ACTION_PAGE
    complete = FULL_ACTIONS.replace(b"non_us", b"us").replace(b"data_quality=all", b"data_quality=complete")
    more = ok(dict(EMPTY_ACTIONS, next_page_token=NEXT))
    for mode, url in [("ids", ids), ("complete", complete)]:
        check(mode, [[more, ok(incomplete)]], filled, market="Event/CorporateActions",
              targets=[url, url.replace(CURSOR, NEXT_QUERY)])
    check("resume", [[more, ok(ALL_GROUPS)]], "Right [(False,True)]", market="Event/Resume",
          targets=[FULL_ACTIONS, FULL_ACTIONS.replace(CURSOR, NEXT_QUERY)])
    check("feedback", [[throttled], [ok({})]], rate_error, "Nothing", "Right ()",
          market="Event/Budget", targets=[BASE + b"categories", b"/v2/stocks/meta/exchanges"])
    partial = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial"
    check("cancel", [[partial], [ok(EMPTY_ACTIONS)]], "Nothing", empty_page,
          market="Event/Cancel", targets=[FULL_ACTIONS, FULL_ACTIONS])
    single("CorporateActions", "timeout", FULL_ACTIONS, partial, "Left HistoryTimeout")
    for size, expected in [(limit, empty_page), (limit + 1, "Left HistoryBodyTooLarge")]:
        body = json.dumps(EMPTY_ACTIONS).encode().ljust(size)
        single("CorporateActions", "bounds", FULL_ACTIONS, response(body=body), expected)
        single("CorporateActions", "gzip", FULL_ACTIONS,
               response(body=gzip.compress(body), headers=b"Content-Encoding: gzip\r\n"), expected)
