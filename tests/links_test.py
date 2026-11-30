"""The crypto and event matchers' rules, and what the scanner prices in a round.

    .venv/bin/python tests/links_test.py          # seconds; no database, no network
"""

import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import links                    # noqa: E402
import scan                     # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def crypto():
    for strike, level in (("61999.99", "62000"), ("0.1599", "0.16"), ("100.2499", "100.25"),
                          ("1004.99", "1005"), ("70000", "70000"), ("0.0049999", "0.005"), ("0.8899", "0.89")):
        check(f"strike {strike} is the level {level}", links.strike_level(strike) == Decimal(level),
              links.strike_level(strike))
    rules = ("If the simple average of the sixty seconds of CF Benchmarks' Bitcoin Real-Time Index (BRTI) before"
             " 12 AM EST is above 61999.99 at 12 AM EST on Nov 30, 2026, then the market resolves to Yes.")
    k = links.kalshi_moment("KXBTCD", "61999.99", rules)
    p = links.poly_moment("Bitcoin above 62,000 on November 30, 12AM ET?",
                          datetime(2026, 11, 30, 5, tzinfo=timezone.utc))
    check("an hourly strike is the same market on both venues", k is not None and k == p, (k, p))
    event = ("If the simple average of CF Benchmarks' Bitcoin Real-Time Index (BRTI) over the 60 seconds immediately"
             " before 11:00am EST on Dec 1, 2026 is above $70000 per bitcoin, then the market resolves to Yes.")
    k = links.kalshi_moment("KXBTCEVENT", "70000", event)
    noon = links.poly_moment("Will the price of Bitcoin be above $70,000 on December 1?",
                             datetime(2026, 12, 1, 17, tzinfo=timezone.utc))
    check("an 11 AM strike is read", k is not None and k[2].hour == 11, k)
    check("a daily Polymarket strike is noon ET", noon is not None and noon[2].hour == 12, noon)
    check("11 AM and noon are not the same market", k != noon)
    check("a moment far from the market's end is refused", links.poly_moment(
        "Bitcoin above 62,000 on November 30, 12AM ET?", datetime(2026, 12, 2, 5, tzinfo=timezone.utc)) is None)
    check("the year comes from the end date", links.poly_moment(
        "Will the price of XRP be above $0.90 on January 2?", datetime(2027, 1, 2, 17, tzinfo=timezone.utc))[2].year == 2027)
    for t in ("KXBTCMAXMON-BTC-26NOV30-8250000", "KXBTCMINY-27JAN01-40000.00", "KXSOLMAXY-1", "KXBTCMAX100-26-X"):
        check(f"{t} is a trimmed-mean market, never paired", bool(links.K_TOUCH.match(t)))
    check("an hourly strike is not one", not links.K_TOUCH.match("KXBTCD-26NOV3000-T62399.99"))


def people():
    same = [("J.D. Vance", "JD Vance"), ("Donald J. Trump", "Donald Trump"), ("Democratic party", "Democratic"),
            ("Alberto Núñez Feijóo", "Alberto Nunez Feijoo"), ("Alexandria Ocasio-Cortez", "Alexandria Ocasio Cortez")]
    for a, b in same:
        check(f"{a} = {b}", links.person_key(a) == links.person_key(b), (links.person_key(a), links.person_key(b)))
    for a, b in (("Donald Trump Jr.", "Donald Trump"), ("Jon Ossoff", "John Ossoff")):
        check(f"{a} is not {b}", links.person_key(a) != links.person_key(b))
    got = links._only([{"n": "Other"}, {"n": "Person N"}, {"n": "Party A"}, {"n": "Ro Khanna"},
                       {"n": "Two Same"}, {"n": "Two  Same"}], "n")
    check("placeholders and doubled names are left out", set(got) == {"ro khanna"}, set(got))
    check("no event pair is listed twice", len({e[:2] for e in links.EVENTS}) == len(links.EVENTS))
    check("every differing pair says how", all(n for _, _, s, n in links.EVENTS if s == "differs"))


def rounds():
    pairs = [{"kalshi_ticker": f"K{i}", "condition_id": f"P{i}"} for i in range(30)]
    groups = {("kalshi", "big"): [f"S{i}" for i in range(6)], ("kalshi", "huge"): [f"H{i}" for i in range(200)]}
    ladders = [("kalshi", f"L{i}", f"M{i}") for i in range(10)]
    want, waits, after = scan.choose(pairs, groups, ladders, {}, cap=20)
    check("never past the cap", all(len(v) <= 20 for v in want.values()))
    check("ladders are priced though the pairs alone would fill it",
          sum(1 for _, a, b in ladders if {a, b} <= want["kalshi"]) >= 2)
    check("what waits is counted", waits["kalshi"] == 30 + 6 + 200 + 20 - len(want["kalshi"]), waits)
    seen, sets_whole, half, rotate = set(), 0, 0, {}
    for _ in range(12):
        want, _, rotate = scan.choose(pairs, groups, ladders, rotate, cap=28)
        seen |= want["kalshi"]
        n = len(want["kalshi"] & set(groups[("kalshi", "big")]))
        sets_whole += n == 6
        half += 0 < n < 6
        check_pair = all((p["kalshi_ticker"] in want["kalshi"]) == (p["condition_id"] in want["poly"]) for p in pairs)
        if not check_pair:
            half += 1
    need = {p["kalshi_ticker"] for p in pairs} | {x for _, a, b in ladders for x in (a, b)} | set(groups[("kalshi", "big")])
    check("every pair, ladder and set that can fit gets its turn, past one that never can", need <= seen, sorted(need - seen)[:5])
    check("a set is priced whole or not at all, a pair on both venues", sets_whole > 0 and half == 0, (sets_whole, half))
    want, waits, after = scan.choose(pairs, {}, ladders, {}, cap=500)
    check("with room for all, nothing waits", waits == {"kalshi": 0, "poly": 0} and after == {}, (waits, after))


if __name__ == "__main__":
    crypto()
    people()
    rounds()
    print("all passed" if not failures else f"{len(failures)} failed")
    sys.exit(1 if failures else 0)
