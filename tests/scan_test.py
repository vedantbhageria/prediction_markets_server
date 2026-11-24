"""The scanner's arithmetic, the viewer's series panel and scanner page, and
the answers to messages from the phone.

    .venv/bin/python tests/scan_test.py

The arithmetic runs on made-up prices; the pages read the real database
(read-only) through the viewer's test client, with the login off.
"""

import os
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import scan as S                # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


def q(venue, id_, bid, ask, bid_size=None, ask_size=None, fees=None):
    return {"venue": venue, "id": id_, "bid": bid, "ask": ask, "bid_size": bid_size,
            "ask_size": ask_size, "open": True, "closes": None, "fees": fees}


def main():
    t0 = time.time()
    # ---- one leg
    k = q("kalshi", "K1", 0.40, 0.42, 100, 50)
    check("YES is bought at the ask", S.leg(k, "yes")["price"] == 0.42 and S.leg(k, "yes")["size"] == 50)
    check("NO is bought at 1 - the YES bid", S.leg(k, "no")["price"] == 0.60 and S.leg(k, "no")["size"] == 100)
    check("no bid, no NO to buy", S.leg(q("kalshi", "K", None, 0.5), "no") is None)
    check("a closed market cannot be bought", S.leg(dict(k, open=False), "yes") is None)
    check("Kalshi's fee is 0.07 x p x (1 - p)", abs(S.fee(k, 0.5) - 0.0175) < 1e-9)
    check("...scaled by the series' fee multiplier",
          abs(S.fee(dict(k, fee_mult=0.5), 0.5) - 0.00875) < 1e-9 and S.fee(dict(k, fee_mult=0), 0.5) == 0)
    check("...and 1 where the multiplier is not known", abs(S.fee(dict(k, fee_mult=None), 0.5) - 0.0175) < 1e-9)
    check("a fee-free series says so on the page",
          S.leg(dict(k, fee_mult=0), "yes")["fee_rule"].startswith("no fee") and S.leg(dict(k, fee_mult=0), "yes")["fee"] == 0)
    check("Polymarket's fee follows the market's schedule",
          abs(S.fee(q("poly", "P", 0, 0, fees={"rate": 0.04, "exponent": 1}), 0.5) - 0.01) < 1e-9
          and S.fee(q("poly", "P", 0, 0), 0.5) == 0)

    # ---- the same question on both venues
    p = q("poly", "0xP", 0.50, 0.52)
    found = S.cross(k, p, "identical")
    check("YES cheap on Kalshi, bid high on Polymarket: YES here, NO there",
          len(found) == 1 and found[0]["key"].endswith(":yn") and abs(found[0]["edge"] - 0.08) < 1e-9, found)
    check("...edge after fees is smaller", found[0]["edge_net"] < found[0]["edge"])
    check("prices that agree find nothing", S.cross(k, q("poly", "0xP", 0.40, 0.42), "identical") == [])
    comp = S.cross(q("kalshi", "K", 0.40, 0.42), q("poly", "0xP", 0.50, 0.52), "complement")
    check("opposite questions: YES on both when the asks add to under $1",
          len(comp) == 1 and comp[0]["key"].endswith(":yy") and abs(comp[0]["edge"] - 0.06) < 1e-9, comp)
    check("the middle-price gap", abs(S.gap(k, p, "identical") - 0.10) < 1e-9
          and abs(S.gap(k, p, "complement") - 0.08) < 1e-9)

    # ---- outcomes where only one can win
    over = [q("kalshi", f"O{i}", b, b + 0.02) for i, b in enumerate((0.50, 0.40, 0.20))]
    s = S.sets("kalshi", "EV", over)
    sell = [x for x in s if x["kind"] == "set_sell"]
    check("YES bids adding to 110%: NO on all three pays at least 2",
          len(sell) == 1 and sell[0]["payout"] == 2 and abs(sell[0]["edge"] - 0.10) < 1e-9, s)
    under = [q("kalshi", f"U{i}", a - 0.02, a) for i, a in enumerate((0.30, 0.30, 0.30))]
    buy = [x for x in S.sets("kalshi", "EV2", under) if x["kind"] == "set_buy"]
    check("YES asks adding to 90%: YES on all three, flagged as needing a complete list",
          len(buy) == 1 and abs(buy[0]["edge"] - 0.10) < 1e-9 and "complete" in buy[0]["note"], buy)
    check("a set that adds up finds nothing",
          S.sets("kalshi", "OK", [q("kalshi", "A", 0.49, 0.51), q("kalshi", "B", 0.49, 0.51)]) == [])

    # ---- ladders
    rows = [{"id": "A65", "group_id": "E", "series": "S", "kind": "threshold", "subject": "bitcoin",
             "comparator": "greater", "low": 65000.0, "unit": "usd", "when_at": "2026-12-31",
             "when_kind": "on", "template": "t", "close_time": None, "bid": 0.60, "ask": 0.62},
            {"id": "A70", "group_id": "E", "series": "S", "kind": "threshold", "subject": "bitcoin",
             "comparator": "greater", "low": 70000.0, "unit": "usd", "when_at": "2026-12-31",
             "when_kind": "on", "template": "t", "close_time": None, "bid": 0.66, "ask": 0.68}]
    chains = list(S.ladder_order(rows).values())
    check("one ladder, likelier (lower level) first", len(chains) == 1 and [r["id"] for r in chains[0]] == ["A65", "A70"])
    worst = S.best_violation(chains[0], lambda r: r)
    check("above 70k bid over above 65k ask is out of order",
          worst and worst[1]["id"] == "A65" and worst[2]["id"] == "A70" and abs(worst[0] - 0.04) < 1e-9, worst)
    lad = S.ladder("kalshi", q("kalshi", "A65", 0.60, 0.62), q("kalshi", "A70", 0.66, 0.68))
    check("...YES on 65k and NO on 70k costs 96 cents for at least $1",
          len(lad) == 1 and abs(lad[0]["cost"] - 0.96) < 1e-9, lad)
    deadlines = [{"id": d, "group_id": f"EV-{d}", "series": "SER", "kind": "deadline", "subject": None,
                  "comparator": None, "low": None, "unit": None, "when_at": w, "when_kind": "by",
                  "template": "Will X happen by ⟨date⟩?", "bid": b, "ask": b + 0.02,
                  "wording": "Will X happen by " + {"MAR": "March 31, 2027", "JUN": "June 30, 2027"}[d] + "?",
                  "close_time": __import__("datetime").datetime.fromisoformat(w + "T23:59:00+00:00")}
                 for d, w, b in (("MAR", "2027-03-31", 0.30), ("JUN", "2027-06-30", 0.25))]
    chains = list(S.ladder_order(deadlines).values())
    check("deadlines in separate events of one series make one ladder, later date first",
          len(chains) == 1 and [r["id"] for r in chains[0]] == ["JUN", "MAR"], chains)
    worst = S.best_violation(chains[0], lambda r: r)
    check("...by March priced above by June is out of order",
          worst and worst[1]["id"] == "JUN" and worst[2]["id"] == "MAR", worst)
    check("a ladder whose price could not be read is skipped",
          S.ladder("kalshi", None, q("kalshi", "A70", 0.66, 0.68)) == []
          and S.ladder("kalshi", q("kalshi", "A65", 0.60, 0.62), None) == [])
    win = {"kind": "outcome", "entity": "Barcelona", "title": "Barcelona vs Villarreal Winner?"}
    draw = {"kind": "outcome", "entity": "FC Barcelona vs. Villarreal CF",
            "title": "Will FC Barcelona vs. Villarreal CF end in a draw?"}
    real = S.R.relate
    S.R.relate = lambda a, b: ("same_outcome", "same named outcome, same timing")
    check("a win is never paired with a draw", S.related(win, draw) is None)
    check("one name inside another's words is not the same outcome",
          S.related(dict(win, title="Who wins?"), dict(draw, title="Who wins?")) is None)
    check("the same name is", S.related(dict(win, title="Barcelona vs Villarreal winner: Barcelona"),
                                        dict(win, title="Will Barcelona win vs Villarreal?")) is not None)
    S.R.relate = real
    # The November 2026 unemployment buckets, as their records were stored.
    k_rate = {"kind": "outcome", "subject": None, "comparator": "is", "placeholder": False,
              "template": "Unemployment rate in ⟨date⟩ 26?", "when": "2026-11-20", "when_kind": "within"}
    p_rate = dict(k_rate, template="Will the ⟨date⟩ 26 unemployment rate be ⟨x⟩?", when_kind="on")
    check("'4.1' and '4.1%' are the same outcome",
          S.R.relate(dict(k_rate, entity="4.1"), dict(p_rate, entity="4.1%"))[0] == "same_outcome")
    for rng in ("≤3.8%", "3.8% or less", "at most 3.8%"):
        label, why = S.R.relate(dict(k_rate, entity="3.8"),
                                dict(p_rate, entity=rng, template="Will the ⟨date⟩ 26 unemployment rate be ≤⟨n⟩?"))
        check(f"exactly 3.8% is not the same outcome as '{rng}'", label != "same_outcome", (label, why))
    label, why = S.R.relate(dict(k_rate, entity="4.6"), dict(p_rate, entity="≥4.6%"))
    check("exactly 4.6% sits inside '≥4.6%': nested, not a pair", label == "nested" and "range" in why,
          (label, why))
    check("'4.6%+' is a range", S.R.bound("4.6%+") == "up" and S.R.bound("10+") == "up")
    check("'≤3.8%' and '≥3.8%' are not the same outcome",
          S.R.relate(dict(p_rate, entity="≤3.8%"), dict(p_rate, entity="≥3.8%"))[0] != "same_outcome")
    check("a plain name is not a range", S.R.bound("Javier Milei") is None and S.R.bound("4.1%") is None)
    from datetime import datetime, timezone
    vague =[{"id": d, "group_id": f"E{d}", "series": "IPH", "kind": "deadline", "subject": None,
              "comparator": None, "low": None, "unit": None, "when_at": w, "when_kind": "by",
              "template": "Will Apple release iPhone 18 before ⟨date⟩?",
              "wording": "Will Apple release iPhone 18 before " + {"JAN": "Jan 1, 2027", "APR": "Apr 1, 2027"}[d] + "?",
              "close_time": datetime(*c, tzinfo=timezone.utc), "bid": b, "ask": b + 0.02}
             for d, w, c, b in (("JAN", "2027", (2027, 1, 1), 0.02), ("APR", "2027-04", (2027, 4, 1), 0.81))]
    chain = list(S.ladder_order(vague).values())[0]
    check("deadlines are ordered by the date in their own wording",
          [r["id"] for r in chain] == ["APR", "JAN"], [r["id"] for r in chain])
    check("...so a sensible pair of prices is not a finding", S.best_violation(chain, lambda r: r)[0] < 0)
    teams = [dict(rows[0], id="NIG", template="Niger wins by more than ⟨n⟩ goals?", low=1.5),
             dict(rows[0], id="MAR", template="Morocco wins by more than ⟨n⟩ goals?", low=2.5)]
    check("two teams' goal margins are not one ladder", S.ladder_order(teams) == {})
    blank = [dict(rows[0], id="SSD", template="Will ⟨x⟩ score over ⟨n⟩ goals?", entity="South Sudan", low=0.5),
             dict(rows[0], id="ANG", template="Will ⟨x⟩ score over ⟨n⟩ goals?", entity="Angola", low=1.5)]
    check("two teams under one blanked-out template are not one ladder", S.ladder_order(blank) == {})
    S.R.relate = lambda a, b: ("same_outcome", "same named outcome, same timing")
    listq = {"kind": "outcome", "entity": "Xavier Bertrand", "title": "x",
             "template": "Will ⟨x⟩ appear on the official candidate list for the first round of the 2027 French presidential election?"}
    winq = {"kind": "outcome", "entity": "Xavier Bertrand", "title": "y",
            "template": "Will ⟨x⟩ win the 2027 French presidential election?"}
    check("'on the candidate list' is not 'wins the election'", S.related(listq, winq) is None)
    check("the same question worded alike is a pair",
          S.related(winq, dict(winq, template="Will ⟨x⟩ win the French presidential election in 2027?")) is not None)
    S.R.relate = real
    pts = [dict(rows[0], id="NCO", wording="Northern Colorado wins by over 1.5 points", low=1.5),
           dict(rows[0], id="MTS", wording="Montana St. wins by over 2.5 points", low=2.5)]
    check("two teams' point margins are not one ladder", S.ladder_order(pts) == {})
    same = [dict(rows[0], id="A", wording="Will Bitcoin be above $65,000 on Dec 31? | $65,000 or above", low=65000.0),
            dict(rows[0], id="B", wording="Will Bitcoin be above $70,000 on Dec 31? | $70,000 or above", low=70000.0)]
    check("the same wording at two levels is", len(S.ladder_order(same)) == 1)
    check("dates and numbers are blanked alike",
          S.shape("release before Jan 1, 2027?") == S.shape("release before Apr 1, 2027?"))
    S.R.relate = lambda a, b: ("same_outcome", "same named outcome, same timing")
    la = {"kind": "outcome", "entity": "Louisiana", "template": "",
          "title": "Will Louisiana have the smallest margin of victory in 2026 United States Senate elections?"}
    lb = {"kind": "outcome", "entity": "Louisiana", "template": "",
          "title": "Will the Louisiana 2026 Senate race be within 5%?"}
    check("'smallest margin' is not 'within 5%'", S.related(la, lb) is None)
    S.R.relate = real
    big = S.cross(q("kalshi", "K", 0.0, 0.01), q("poly", "0xP", 0.95, 0.98), "identical")
    check("a huge cross-venue edge is flagged as a likely wrong pair", big and "not the same" in big[0]["note"])
    D = S.deadline
    check("deadlines are read from the wording",
          D("Will X happen before Jan 1, 2027?") == D("Will X happen before 2027?") == D("X by December 31, 2026?")
          == D("Will X happen in 2026?") and D("Will Trump endorse Vance?") is None
          and str(D("endorse Vance before Mar 1, 2028?")) == "2028-02-29")
    S.R.relate = lambda a, b: ("identical", "same")
    v1 = {"kind": "deadline", "title": "Will Trump endorse Vance in the 2028 presidential election before Mar 1, 2028?"}
    v2 = {"kind": "deadline", "title": "Will Trump endorse Vance in the 2028 US Presidential election?"}
    check("a question with a deadline is not the one without", S.related(v1, v2) is None)
    e1 = {"kind": "threshold", "title": "Will Ethereum exceed $3,000 before 2027?"}
    e2 = {"kind": "threshold", "title": "Will Ethereum hit $3k by December 31, 2027?"}
    check("...nor one a year later", S.related(e1, e2) is None)
    check("the same deadline said two ways is a pair",
          S.related(e1, dict(e2, title="Will Ethereum hit $3k by December 31, 2026?")) is not None)
    S.R.relate = real
    check("direction is the record's, and the wording can veto it",
          S.direction("Will EUR/USD hit 1.00 (Low) in 2026?", "greater") is None
          and S.direction("Bitcoin above $70,000", "greater") is True
          and S.direction("Bitcoin above $70,000", "less") is None
          and S.direction("How many will New York lose? | At least 23", "less") is None
          and S.direction("Will exactly 6 Starship launches reach space?", "greater") is None
          and S.direction("debut in the top 10 of the leaderboard", "less") is None
          and S.direction("Jacksonville: #4 seed or better", "less") is None
          and S.direction("How many launches", "greater") is True
          and S.direction("Will the US meet its climate goals? | By 2030", "greater") is None
          and S.direction("Bitcoin below $50,000", "less") is False)
    from datetime import timedelta
    soon = (S.now_utc() + timedelta(days=730)).isoformat()
    check("9 cents on 91 over two years is under 5% a year", 0.045 < S.yearly(0.09, 0.91, soon) < 0.05)
    check("no closing date, no yearly figure", S.yearly(0.09, 0.91, None) is None)
    check("Kalshi's year-less dates take the closing year",
          S.record({"when_at": "--12-17", "close_time": date(2026, 12, 17)})["when"] == "2026-12-17")

    # ---- messages from the phone
    import check as daily
    check("help lists the commands", "note TEXT" in daily.answer("help")[1])
    check("an unknown word says so", daily.answer("blah")[0] == "Not a command")
    check("note with nothing to add is refused", daily.answer("note")[0] == "Nothing added")
    title, body = daily.answer("status")
    check("status answers with programs and venues",
          title == "Status" and "Kalshi markets read" in body and "Disk" in body, body)
    check("check answers", daily.answer("check")[0] == "Daily check")

    # ---- the viewer
    import db
    import viewer
    viewer.LOGIN_USER = None
    c = viewer.app.test_client()
    k = db.query("SELECT ticker FROM kalshi_markets WHERE close_time > now() ORDER BY volume DESC NULLS LAST LIMIT 1")
    if k:
        d = c.get("/series?table=kalshi_candles&ticker=" + k[0]["ticker"]).get_json()
        check("the series panel lists the market's series, itself included",
              d["kind"] == "series" and any(r["id"] == k[0]["ticker"] for r in d["rows"]), d.get("error"))
        check("...each with expiry and a link",
              all("close" in r and r["href"].startswith("/table/kalshi_candles") for r in d["rows"]))
        page = c.get("/table/kalshi_candles?ticker=" + k[0]["ticker"]).get_data(as_text=True)
        check("a market page has the series button and panel", "panel('series')" in page and 'id="series"' in page)
    p = db.query("SELECT condition_id FROM poly_markets WHERE closed IS NOT TRUE AND event_id IS NOT NULL"
                 " ORDER BY volume DESC NULLS LAST LIMIT 1")
    if p:
        d = c.get("/series?table=poly_candles&ticker=" + p[0]["condition_id"]).get_json()
        check("a Polymarket market's panel lists its event", d.get("kind") == "event" and d["rows"], d.get("error"))
    check("a missing market says so", c.get("/series?table=kalshi_candles&ticker=NOPE").get_json().get("error"))
    r = c.get("/scan")
    check("the scanner page opens", r.status_code == 200 and "Scanner" in r.get_data(as_text=True))
    check("the top bar links to it", 'href="/scan"' in r.get_data(as_text=True))

    print(f"\n{len(failures)} failed, {time.time() - t0:.0f}s")
    if failures:
        sys.exit(1)
    print("PASSED: every check")


if __name__ == "__main__":
    main()
