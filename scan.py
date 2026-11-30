"""The scanner: price gaps between Kalshi and Polymarket, and prices that do
not add up within a venue. It only reports; nothing is ever traded.

    python scan.py            # run forever (the scan service)
    python scan.py --once     # one pair search and one price check, then exit

Two kinds of work:

  Links (every LINK_SECONDS, and at start): links.py finds the same market
  on both venues -- sports by league, date, teams and line; crypto strikes
  by coin, level and moment; Fed decisions by meeting and move; the rest by
  wording (search_pairs below: nearest template vectors, then relate.py's
  rules and a word-for-word check of what is asked) -- into market_links.
  A link a person rejected, or one whose prices disagree too far to be the
  same market (until a person confirms it), is not priced.

  Price check (every ROUND_SECONDS). Fresh prices are read from the venues
  for every paired market and for every candidate below, and each is
  worked out as a set of purchases that pays a known amount whatever
  happens:

      cross    same question on both venues: YES on one, NO on the other
               (for a complement pair: YES on both, or NO on both). Pays 1.
      set      outcomes of one question where only one can win (Kalshi
               "mutually exclusive" events, Polymarket negRisk events).
               set_sell: NO on every outcome with a bid; pays at least one
               less than the number bought, so it profits when the YES bids
               add to more than 100%. set_buy: YES on every outcome; pays 1
               only if one of them must happen, so it profits when the asks
               add to less than 100% -- but only if the list is complete.
      ladder   the same question at two levels or deadlines, where one paying
               implies the other does ("above 70k" -> "above 65k"; "by March"
               -> "by June"): YES on the likelier, NO on the less likely.
               Pays at least 1, so it profits when the less likely one's bid
               is above the likelier one's ask.

  Candidates for sets and ladders come from the prices stored with the
  markets (up to a few hours old), with some slack; only fresh prices decide.

  edge      payout - cost, per contract, before fees
  edge_net  after an estimate of each venue's taker fee (FEES below): an
            estimate, as is everything here -- the venues' rules for
            settling can differ even for the "same" question, so read both
            before trusting a cross-venue pair.

Findings go into scan_findings: one row per opportunity, from when it was
first seen until it went (ended_at), so how long gaps last can be studied.
The latest state and the biggest gaps between the venues (not locked in,
just far apart) go to data/state/scan.json for the viewer's /scan page.
"""

import argparse
import json
import logging
import re
import signal
import threading
import time
from datetime import date, datetime, timedelta, timezone

import db
import paths
import ratelimit
import relate as R
import store
import venues

log = logging.getLogger("scan")

LINK_SECONDS = 300          # how often links.py looks for the same markets again
ROUND_SECONDS = 300         # how often prices are checked
NEAREST = 20                # Polymarket templates read per Kalshi template
MAX_COSINE = 0.22           # template distance beyond which nothing is compared
TEMPLATE_BATCH = 300
MAX_LIVE = 4000             # markets per venue whose prices are read per round
SLACK = 0.01                # how far stored prices may miss and still be checked
GAP_MIN = 0.05              # a gap between the venues listed when at least this
KALSHI_FEE = 0.07           # Kalshi's taker fee: 0.07 x price x (1 - price), estimated
STATE = paths.state("scan.json")
KEEP_DAYS = 90              # ended findings kept this long
UP = {"greater", "greater_or_equal"}
DOWN = {"less", "less_or_equal"}
STRONG = {"identical", "complement", "same_outcome"}
PAIR_WORDING = 0.5          # share of a question's words two venues' questions must share
PAIR_TITLE = 0.5            # share of title words a pair of named-outcome questions must share
SUSPECT = 0.15              # a cross-venue edge above this is usually a wrong pair
PAIR_COSINE = 0.15          # and their wordings' vector distance at most this


def now_utc():
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Quotes: one market's prices, from a venue's payload (stored or fresh)
# ---------------------------------------------------------------------------

def _num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def kalshi_quote(m):
    return {"venue": "kalshi", "id": m.get("ticker"), "event": m.get("event_ticker"),
            "bid": _num(m.get("yes_bid_dollars")), "ask": _num(m.get("yes_ask_dollars")),
            "bid_size": _num(m.get("yes_bid_size_fp")), "ask_size": _num(m.get("yes_ask_size_fp")),
            "open": m.get("status") in ("active", "open"), "closes": m.get("close_time"),
            "fees": None, "fee_mult": None}


def poly_quote(m):
    fees = None
    if str(m.get("feesEnabled")).lower() == "true":
        s = m.get("feeSchedule")
        try:
            s = json.loads(s) if isinstance(s, str) else s
        except ValueError:
            s = None
        if isinstance(s, dict) and _num(s.get("rate")) is not None:
            fees = {"rate": float(s["rate"]), "exponent": _num(s.get("exponent")) or 1.0}
    return {"venue": "poly", "id": m.get("conditionId"),
            "bid": _num(m.get("bestBid")), "ask": _num(m.get("bestAsk")),
            "bid_size": None, "ask_size": None,
            "open": (m.get("active") is not False and not m.get("closed")
                     and m.get("acceptingOrders") is not False),
            "closes": m.get("endDate"), "fees": fees}


def kalshi_mult(q):
    """The series' fee multiplier (0.5 on some, 0 on fee-free ones); 1, the
    usual, where it is not known."""
    m = q.get("fee_mult")
    return 1.0 if m is None else float(m)


def fee(q, price):
    """Estimated taker fee for one contract bought at `price`."""
    if q["venue"] == "kalshi":
        return KALSHI_FEE * kalshi_mult(q) * price * (1 - price)
    f = q.get("fees")
    if not f:
        return 0.0
    return f["rate"] * (price * (1 - price)) ** f["exponent"]


def leg(q, side):
    """Buying one contract of `side` ('yes' or 'no') of this market, at the
    best offer: YES at the ask; NO at 1 - the YES bid. None if there is
    nothing to buy."""
    if q is None or not q.get("open"):
        return None
    if side == "yes":
        price, size = q.get("ask"), q.get("ask_size")
    else:
        bid = q.get("bid")
        price, size = (None if bid is None else 1 - bid), q.get("bid_size")
    if price is None or not 0 < price < 1:
        return None
    # How the price and the fee were arrived at, for the page to show.
    basis = (f"the best offer to sell YES (ask) is {q['ask']:.4f}" if side == "yes" else
             f"NO costs 1 - the best bid for YES ({q['bid']:.4f}) = {price:.4f}")
    if q["venue"] == "kalshi":
        mult = kalshi_mult(q)
        rate = KALSHI_FEE * mult
        rule = (f"{KALSHI_FEE} x p x (1 - p)" if mult == 1 else
                "no fee on this series (multiplier 0)" if mult == 0 else
                f"{KALSHI_FEE} x {mult:g} x p x (1 - p) (series fee multiplier {mult:g})")
    elif q.get("fees"):
        f = q["fees"]
        rule, rate = f"{f['rate']} x (p x (1 - p))^{f['exponent']:g}", f["rate"]
    else:
        rule, rate = "no fee on this market", 0
    return {"venue": q["venue"], "id": q["id"], "side": side, "price": round(price, 4),
            "fee": round(fee(q, price), 4), "size": size, "basis": basis, "fee_rule": rule,
            "fee_rate": rate, "bid": q.get("bid"), "ask": q.get("ask")}


def combo(kind, key, legs, payout, note=None):
    """A set of purchases that pays at least `payout` whatever happens, or
    None if one of them cannot be bought."""
    if not legs or any(x is None for x in legs):
        return None
    cost = sum(x["price"] for x in legs)
    fees = sum(x["fee"] for x in legs)
    sizes = [x["size"] for x in legs if x["size"] is not None]
    return {"kind": kind, "key": key, "legs": legs, "cost": round(cost, 4),
            "payout": payout, "edge": round(payout - cost, 4),
            "edge_net": round(payout - cost - fees, 4),
            "size": min(sizes) if sizes else None, "note": note}


def mid(q):
    if q and q.get("bid") and q.get("ask") and 0 < q["bid"] <= q["ask"] < 1:
        return (q["bid"] + q["ask"]) / 2
    return None


# ---------------------------------------------------------------------------
# The three kinds of finding
# ---------------------------------------------------------------------------

def cross(k, p, relation):
    """Both ways round for one pair of markets across the venues."""
    tag = f"cross:{k['id']}:{p['id']}"
    if relation == "complement":
        options = [("yy", [leg(k, "yes"), leg(p, "yes")]), ("nn", [leg(k, "no"), leg(p, "no")])]
    else:
        options = [("yn", [leg(k, "yes"), leg(p, "no")]), ("ny", [leg(k, "no"), leg(p, "yes")])]
    out = []
    for name, legs in options:
        c = combo("cross", f"{tag}:{name}", legs, 1)
        if c and c["edge"] > 0:
            c["relation"] = relation
            if c["edge"] > SUSPECT:
                c["note"] = ("an edge this large between the venues usually means the two questions"
                             " are not the same: read both sets of rules")
            out.append(c)
    return out


def gap(k, p, relation):
    """How far apart the two venues' middle prices are (complement turned
    round), or None."""
    a, b = mid(k), mid(p)
    if a is None or b is None:
        return None
    return abs(a - (1 - b if relation == "complement" else b))


def sets(venue, group, quotes):
    """The two ways to buy a whole set of outcomes where only one can win."""
    out = []
    sell = [leg(q, "no") for q in quotes]
    sell = [x for x in sell if x is not None]
    if len(sell) >= 2:
        c = combo("set_sell", f"set_sell:{venue}:{group}", sell, len(sell) - 1)
        if c and c["edge"] > 0:
            out.append(c)
    buy = [leg(q, "yes") for q in quotes]
    if len(buy) >= 2:
        c = combo("set_buy", f"set_buy:{venue}:{group}", buy, 1,
                  note="pays only if one of these outcomes must happen: check the list is complete")
        if c and c["edge"] > 0:
            out.append(c)
    return out


def ladder(venue, likelier, less):
    """YES on the likelier, NO on the less likely: pays at least 1. Nothing
    where either price could not be read this round."""
    if likelier is None or less is None:
        return []
    c = combo("ladder", f"ladder:{venue}:{likelier['id']}:{less['id']}",
              [leg(likelier, "yes"), leg(less, "no")], 1)
    return [c] if c and c["edge"] > 0 else []


# ---------------------------------------------------------------------------
# Pair search
# ---------------------------------------------------------------------------

KALSHI_RECORDS = """
    SELECT p.*, m.title, m.raw->>'yes_sub_title' AS sub, m.close_time FROM propositions p
    JOIN kalshi_markets m ON m.ticker = p.market_id
    WHERE p.venue = 'kalshi' AND NOT p.placeholder AND m.close_time > now()
      AND p.template = ANY(%s)"""
POLY_RECORDS = """
    SELECT p.*, m.question AS title, m.end_date AS close_time FROM propositions p
    JOIN poly_markets m ON m.condition_id = p.market_id
    WHERE p.venue = 'poly' AND NOT p.placeholder AND m.closed IS NOT TRUE
      AND p.template = ANY(%s)"""
NEAREST_SQL = """
    SELECT k.template AS kt, n.template AS pt, n.d FROM templates k
    CROSS JOIN LATERAL (
        SELECT t.template, t.embedding <=> k.embedding AS d FROM templates t
        WHERE t.poly_open ORDER BY t.embedding <=> k.embedding LIMIT %s) n
    WHERE k.kalshi_open AND k.template = ANY(%s) AND n.d <= %s"""


def record(row):
    r = dict(row)
    r["when"] = r.pop("when_at", None)
    # Kalshi often states a day without the year ("--12-17"): the year the
    # market closes in.
    if r["when"] and r["when"].startswith("--") and r.get("close_time"):
        r["when"] = f"{r['close_time'].year}-{r['when'][2:]}"
    return r


def _buckets(records):
    """Polymarket records indexed so only plausible partners are compared:
    thresholds by level, named outcomes by each word of the name, the rest
    by kind."""
    by = {}
    for r in records:
        for key in _keys(r):
            by.setdefault(key, []).append(r)
    return by


def _keys(r):
    if r["kind"] == "threshold" and r.get("low") is not None:
        return [("level", round(r["low"], 2))]
    if r["kind"] in ("outcome", "matchup") and r.get("entity"):
        return [("word", w) for w in R.words(r["entity"])] or [("kind", r["kind"])]
    return [("kind", r["kind"])]


DRAW = re.compile(r"\b(draw|draws|tie|tied|ties)\b", re.I)


def _abbreviates(a, b):
    """One name is the other cut short, word for word ("Los Angeles R",
    "Los Angeles Rams"); two words at least."""
    wa, wb = re.findall(r"[a-z0-9]+", a.lower()), re.findall(r"[a-z0-9]+", b.lower())
    short, long_ = (wa, wb) if len(wa) <= len(wb) else (wb, wa)
    return (len(short) >= 2 and long_[:len(short) - 1] == short[:-1]
            and long_[len(short) - 1].startswith(short[-1]))


MONTH_NO = {m: i + 1 for i, m in enumerate(
    ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"))}
DATED = re.compile(r"\b(before|by|until|through|on)\s+(?:the end of\s+)?([a-z]{3})[a-z]*\.?\s+(\d{1,2})"
                   r"(?:st|nd|rd|th)?,?\s+(\d{4})", re.I)
YEARED = re.compile(r"\b(before|by|in|during|by the end of|end of)\s+(\d{4})\b", re.I)


def deadline(title):
    """The last day a question's wording says it runs to, or None: "before
    Jan 1, 2027" and "before 2027" are 31 Dec 2026; "in 2026" is too."""
    t = title or ""
    m = DATED.search(t)
    if m and m.group(2).lower() in MONTH_NO:
        try:
            d = date(int(m.group(4)), MONTH_NO[m.group(2).lower()], int(m.group(3)))
        except ValueError:
            return None
        return d - timedelta(days=1) if m.group(1).lower() == "before" else d
    m = YEARED.search(t)
    if m:
        y = int(m.group(2))
        return date(y - 1, 12, 31) if m.group(1).lower() == "before" else date(y, 12, 31)
    return None


GOES_UP = re.compile(r"\b(above|over|exceeds?|more than|at least|or (more|higher|above)|higher than|"
                     r"greater than)|\(high\)|\d\+", re.I)
GOES_DOWN = re.compile(r"\b(below|under|less than|at most|or (less|fewer|lower|below)|lower than|fewer than|"
                       r"dips?|drops?|falls?)|\(low\)", re.I)
NOT_A_RUNG = re.compile(r"\b(exactly|between|hit|hits|reach|reaches|touch|touches|top \d+|seed|rank(ed)?|"
                        r"or better|or worse|place|by \d{4})\b", re.I)
# "Ceasefire continues through December": the later date is the harder one.
LASTING = re.compile(r"\b(continues?|remains?|stays?|still|lasts?|holds?|survives?|through)\b", re.I)


def direction(wording, comparator):
    """Which way a threshold question points -- True up, False down -- or
    None where it cannot be relied on. The record's comparator decides, and
    the wording can only veto it: "hit 1.00 (Low)" recorded as a rise,
    "at least 23 lost" recorded as "fewer than 100 remain" (the two numbers
    run opposite ways), "exactly 6", a bare "hit 30%", "top 10" and "#4 seed
    or better" are all left out rather than guessed at."""
    w = wording or ""
    if NOT_A_RUNG.search(w):
        return None
    up, down = bool(GOES_UP.search(w)), bool(GOES_DOWN.search(w))
    base = comparator in UP
    if up and down:
        return None
    if (up or down) and up != base:
        return None
    return base


def related(k, p):
    """The relation between a Kalshi and a Polymarket record if it is one a
    trade can lean on, else None. Stricter than the title-matching panel: a
    wrong pair here reads as free money.

      - a draw is an outcome of its own: "Barcelona wins" is never "Barcelona
        vs Villarreal ends in a draw", however much of the wording they share;
      - a named outcome must be the same name (or one cut short of the
        other), not merely one name inside the other's words."""
    label, why = R.relate(k, p)
    if label not in STRONG or (label == "same_outcome" and "same timing" not in why):
        return None
    # The same kind of question, worded mostly alike: "on the candidate list"
    # is not "wins the election", "scores first" is not "wins", however the
    # names line up.
    kinds = {k.get("kind"), p.get("kind")}
    if len(kinds) > 1 and not kinds <= {"outcome", "matchup"}:
        return None
    if k.get("template") and p.get("template") and R.question_similarity(k, p)[0] < PAIR_WORDING:
        return None
    if bool(DRAW.search(k.get("title") or "")) != bool(DRAW.search(p.get("title") or "")):
        return None
    # The date each question runs to, where its wording gives one: "before
    # Mar 1, 2028" is not the same question with no date, or with another.
    da, db_ = deadline(k.get("title")), deadline(p.get("title"))
    if (da is None) != (db_ is None) or (da and abs((da - db_).days) > 1):
        return None
    if {k.get("kind"), p.get("kind")} <= {"outcome", "matchup"}:
        a, b = R.words(k.get("title") or ""), R.words(p.get("title") or "")
        if a and b and len(a & b) / len(a | b) < PAIR_TITLE:
            return None
    if k.get("entity") or p.get("entity"):
        a, b = k.get("entity") or "", p.get("entity") or ""
        if R.norm(a) != R.norm(b) and not _abbreviates(a, b):
            return None
    extra = asked_differently(k, p)
    if extra:
        return None
    return label, why


# Words that never change what is asked, beyond relate.py's stop words.
FILLER = {"announced", "officially", "formally", "publicly", "again", "yet", "ever", "anyone",
          "official", "market", "question", "resolve", "yes", "no", "outcome", "happen", "occur",
          "reach", "hit", "above", "below", "over", "under", "least", "most", "more", "less",
          "than", "or", "higher", "lower", "greater", "fewer", "exactly", "between"}
SAME_WORD = {"win": "win", "wins": "win", "won": "win", "winner": "win", "victory": "win",
             "nominee": "nominat", "nominated": "nominat", "nomination": "nominat",
             "elected": "win", "release": "releas", "released": "releas", "releases": "releas",
             "launch": "releas", "launches": "releas", "launched": "releas",
             "democrats": "democrat", "democratic": "democrat", "republicans": "republican",
             "presidential": "president", "president": "president", "us": "united states"}


def _asked(r, names):
    """The words of what a question asks: its title and outcome, less the
    named outcome, numbers, dates, months and words that change nothing."""
    text = " ".join(x for x in (r.get("title"), r.get("sub")) if x)
    out = set()
    for w in R.words(text):
        w = SAME_WORD.get(w, w)
        if (w in FILLER or w in names or R.norm(w) in deadline_words or len(w) <= 2
                or re.fullmatch(r"\d.*", w)):
            continue
        out.add(w[:6])
    return out


deadline_words = {"jan", "january", "feb", "february", "mar", "march", "apr", "april", "may", "jun",
                  "june", "jul", "july", "aug", "august", "sep", "sept", "september", "oct", "october",
                  "nov", "november", "dec", "december", "end", "before", "after", "by", "until",
                  "through", "et", "edt", "est", "pm", "am"}


def asked_differently(k, p):
    """The content words one question has and the other has not ("qualify
    for the runoff" against "win"), or an empty set. The named outcome and
    the subject are left out: those are compared on their own."""
    names = R.words(" ".join(x for x in (k.get("entity"), p.get("entity"), k.get("subject"),
                                         p.get("subject")) if x))
    a, b = _asked(k, names), _asked(p, names)
    diff = a ^ b
    # A word one side has that the other only abbreviates is the same word.
    diff = {w for w in diff if not any((x.startswith(w) or w.startswith(x)) and x != w for x in a | b)}
    return diff if len(diff) > 1 or any(w.startswith(c) for w in diff for c in R.CRITICAL) else set()


def search_pairs(stop):
    """{(ticker, condition id): (label, why, text distance)} -- the general
    matcher behind links.py -- or None if it could not run."""
    started = time.time()
    with db.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_extension WHERE extname = 'vector'")
        if not cur.fetchone():
            log.warning("pgvector is not enabled: no pairs can be searched for")
            return None
        cur.execute("SELECT template FROM templates WHERE kalshi_open")
        templates = [r["template"] for r in cur.fetchall()]
    pairs, compared = {}, 0
    for i in range(0, len(templates), TEMPLATE_BATCH):
        if stop.is_set():
            return None
        batch = templates[i:i + TEMPLATE_BATCH]
        with db.cursor() as cur:
            cur.execute("SET LOCAL hnsw.ef_search = 64")
            cur.execute(NEAREST_SQL, (NEAREST, batch, MAX_COSINE))
            near = {}
            for r in cur.fetchall():
                near.setdefault(r["kt"], {})[r["pt"]] = float(r["d"])
            if not near:
                continue
            cur.execute(KALSHI_RECORDS, (list(near),))
            kalshi = [record(r) for r in cur.fetchall()]
            cur.execute(POLY_RECORDS, (list({t for d in near.values() for t in d}),))
            poly = [record(r) for r in cur.fetchall()]
        by_template = {}
        for p in poly:
            by_template.setdefault(p["template"], []).append(p)
        for k in kalshi:
            mine = [p for t in near.get(k["template"], {}) for p in by_template.get(t, [])]
            index = _buckets(mine)
            seen = set()
            for key in _keys(k):
                for p in index.get(key, []):
                    if p["market_id"] in seen:
                        continue
                    seen.add(p["market_id"])
                    compared += 1
                    if near[k["template"]][p["template"]] > PAIR_COSINE:
                        continue
                    found = related(k, p)
                    if found:
                        pairs[(k["market_id"], p["market_id"])] = (
                            found[0], found[1], near[k["template"]][p["template"]])
    log.info("pair search: %s pairs from %s Kalshi templates (%s compared) in %.0fs",
             f"{len(pairs):,}", f"{len(templates):,}", f"{compared:,}", time.time() - started)
    return pairs


# ---------------------------------------------------------------------------
# Candidates for sets and ladders, from the stored prices
# ---------------------------------------------------------------------------

SET_SQL = {
    "kalshi": """SELECT m.event_ticker AS grp, m.ticker AS id,
                        (m.raw->>'yes_bid_dollars')::float AS bid, (m.raw->>'yes_ask_dollars')::float AS ask
                 FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
                 WHERE e.mutually_exclusive AND m.close_time > now()""",
    "poly": """SELECT event_id AS grp, condition_id AS id,
                      (raw->>'bestBid')::float AS bid, (raw->>'bestAsk')::float AS ask
               FROM poly_markets WHERE closed IS NOT TRUE AND event_id IS NOT NULL
                 AND (raw->>'negRisk')::boolean""",
}
LADDER_SQL = {
    "kalshi": """SELECT p.market_id AS id, p.group_id, e.series_ticker AS series, p.kind, p.subject,
                        p.entity, p.comparator, p.low, p.unit, p.when_at, p.when_kind, p.template, m.close_time,
                        concat_ws(' | ', m.title, m.raw->>'yes_sub_title') AS wording,
                        (m.raw->>'yes_bid_dollars')::float AS bid, (m.raw->>'yes_ask_dollars')::float AS ask
                 FROM propositions p JOIN kalshi_markets m ON m.ticker = p.market_id
                 JOIN kalshi_events e ON e.event_ticker = m.event_ticker
                 WHERE p.venue = 'kalshi' AND NOT p.placeholder AND m.close_time > now()
                   AND ((p.kind = 'threshold' AND p.comparator IN ('greater', 'greater_or_equal',
                         'less', 'less_or_equal')) OR (p.kind = 'deadline' AND p.when_kind = 'by'))""",
    "poly": """SELECT p.market_id AS id, p.group_id, NULL AS series, p.kind, p.subject, p.entity,
                      p.comparator, p.low,
                      p.unit, p.when_at, p.when_kind, p.template, m.end_date AS close_time,
                      m.question AS wording,
                      (m.raw->>'bestBid')::float AS bid, (m.raw->>'bestAsk')::float AS ask
               FROM propositions p JOIN poly_markets m ON m.condition_id = p.market_id
               WHERE p.venue = 'poly' AND NOT p.placeholder AND m.closed IS NOT TRUE
                 AND ((p.kind = 'threshold' AND p.comparator IN ('greater', 'greater_or_equal',
                       'less', 'less_or_equal')) OR (p.kind = 'deadline' AND p.when_kind = 'by'))""",
}


def set_groups():
    """{(venue, group): [market ids]} for every set whose stored prices come
    within SLACK of adding up wrong."""
    out = {}
    for venue, sql in SET_SQL.items():
        groups = {}
        for r in db.query(sql):
            groups.setdefault(r["grp"], []).append(r)
        for grp, rows in groups.items():
            if len(rows) < 2:
                continue
            bids = sum(r["bid"] for r in rows if r["bid"] and 0 < r["bid"] < 1)
            asks = [r["ask"] for r in rows]
            cheap = all(a and 0 < a < 1 for a in asks) and sum(asks) <= 1 + SLACK
            if bids >= 1 - SLACK or cheap:
                out[(venue, grp)] = [r["id"] for r in rows]
    return out


MONTHS = (r"\b(jan(uary)?|feb(ruary)?|mar(ch)?|apr(il)?|may|june?|july?|aug(ust)?|"
          r"sep(t(ember)?)?|oct(ober)?|nov(ember)?|dec(ember)?|q[1-4])\b")


def shape(wording):
    """A market's own wording with every number and date blanked: two markets
    are rungs of one ladder only if nothing but those differs. Records blank
    out names too, which made "Northern Colorado wins by over 1.5" and
    "Montana St. wins by over 2.5" one ladder."""
    t = R.norm(wording or "")
    t = re.sub(MONTHS, "#", t)
    return re.sub(r"\s+", " ", re.sub(r"[\d.,$%+-]+", "#", t)).strip()


def ladder_order(rows):
    """The ladders in these records: {group key: [records, likeliest first]}.
    A threshold's likelier end is the lower level for "above", the higher for
    "below"; a deadline's is the later date. Thresholds ladder within one
    event (one date); deadlines across a whole Kalshi series."""
    groups = {}
    for r in rows:
        r = record(r)
        if r["kind"] == "threshold":
            if r["low"] is None:
                continue
            up = direction(r.get("wording"), r["comparator"])
            if up is None:
                continue
            # The template too: "Niger wins by more than 1.5 goals" and
            # "Morocco wins by more than 2.5 goals" share a subject but are not
            # one ladder.
            # The named team or player too: templates blank the name out.
            key = ("t", r["group_id"], R.norm(r["subject"]), r["when"], r["unit"], up, r["template"],
                   R.norm(r.get("entity")), shape(r.get("wording")))
            r["_rank"] = r["low"]
            rank = r["low"] if up else -r["low"]
        else:
            # Deadlines: Kalshi often lists each date as its own event in one
            # series ("by March", "by June"), so the series is the ladder. Ordered
            # by when each market closes (its deadline), not by the date read
            # from the wording, which is sometimes only a year ("before 2027").
            # The date in the market's own wording orders the rungs; without
            # one, nothing is assumed (two markets of one event often share a
            # closing time, and "before 2027" is not "2027").
            end = deadline(r.get("wording"))
            if end is None or LASTING.search(r.get("wording") or ""):
                continue
            key = ("d", r.get("series") or r["group_id"], r["template"], R.norm(r.get("entity")), shape(r.get("wording")))
            r["_rank"] = end
            rank = -end.toordinal()
        groups.setdefault(key, []).append((rank, r))
    return {k: [r for _, r in sorted(v, key=lambda x: x[0])] for k, v in groups.items() if len(v) > 1}


def best_violation(chain, price):
    """(likelier, less likely) where the less likely one's bid most exceeds
    the likelier one's ask, using price(record) -> quote; or None. Records of
    the same level are not compared with each other."""
    best, cheapest, tier, tier_rank = None, None, [], None
    for r in chain:
        rank = r.get("_rank", r.get("low"))
        if rank != tier_rank:
            for t in tier:
                q = price(t)
                if q and q.get("ask") and 0 < q["ask"] < 1 and (cheapest is None or q["ask"] < cheapest[0]):
                    cheapest = (q["ask"], t)
            tier, tier_rank = [], rank
        tier.append(r)
        q = price(r)
        if cheapest and q and q.get("bid") and 0 < q["bid"] < 1:
            edge = q["bid"] - cheapest[0]
            if best is None or edge > best[0]:
                best = (edge, cheapest[1], r)
    return None if best is None else best


def ladder_candidates():
    """[(venue, likelier id, less likely id)] whose stored prices come within
    SLACK of being out of order."""
    out = []
    for venue, sql in LADDER_SQL.items():
        rows = db.query(sql)
        for chain in ladder_order(rows).values():
            found = best_violation(chain, lambda r: r)
            if found and found[0] >= -SLACK:
                out.append((venue, found[1]["id"], found[2]["id"]))
    return out


# ---------------------------------------------------------------------------
# A round
# ---------------------------------------------------------------------------

def fresh(kalshi_ids, poly_ids, stop=None):
    """({(venue, id): quote}, [problems]) read from the venues now."""
    quotes, problems = {}, []
    # A batch at a time: one batch the network drops costs that batch, not
    # the venue (an hour of prices was once thrown away for one failure).
    jobs = [("kalshi", "Kalshi", sorted(kalshi_ids), venues.KALSHI_BATCH,
             lambda b: venues.kalshi_markets(b, timeout=20, attempts=2), kalshi_quote),
            ("poly", "Polymarket", sorted(poly_ids), venues.GAMMA_BATCH, venues.poly_markets, poly_quote)]
    with ratelimit.using("scan"):
        for venue, label, ids, size, read, quote in jobs:
            batches = [ids[i:i + size] for i in range(0, len(ids), size)]
            failed, why = 0, ""
            for n, batch in enumerate(batches):
                if stop is not None and stop.is_set():
                    break
                if failed >= 3 and failed == n:      # nothing got through: stop asking
                    failed = len(batches)
                    break
                try:
                    for m in read(batch):
                        q = quote(m)
                        quotes[(venue, q["id"])] = q
                except Exception as exc:
                    failed, why = failed + 1, type(exc).__name__
            if failed:
                problems.append(f"{label}: {failed} of {len(batches)} price requests failed ({why})")
    fee_multipliers(quotes)
    return quotes, problems


def fee_multipliers(quotes):
    """Each Kalshi quote's series fee multiplier, through its event."""
    events = sorted({q["event"] for q in quotes.values() if q["venue"] == "kalshi" and q.get("event")})
    if not events:
        return
    try:
        mult = {r["event_ticker"]: r["m"] for r in db.query(
            "SELECT e.event_ticker, s.fee_multiplier AS m FROM kalshi_events e"
            " JOIN kalshi_series s USING (series_ticker) WHERE e.event_ticker = ANY(%s)", (events,))}
    except Exception as exc:                # an unknown multiplier counts as 1, the usual
        log.warning("fee multipliers not read: %s: %s", type(exc).__name__, exc)
        return
    for q in quotes.values():
        if q["venue"] == "kalshi":
            q["fee_mult"] = mult.get(q.get("event"))


def yearly(edge_net, cost, closes_at):
    """What the edge after fees comes to per year on the money tied up,
    until the last market closes (simple, not compounded), or None."""
    try:
        days = (datetime.fromisoformat(closes_at) - now_utc()).total_seconds() / 86400
    except (TypeError, ValueError):
        return None
    if days <= 0 or not cost or cost <= 0:
        return None
    return round(edge_net / cost * 365 / max(days, 1), 4)


def titles(findings, gaps):
    """Readable names for every market mentioned."""
    k = {x["id"] for f in findings for x in f["legs"] if x["venue"] == "kalshi"} | \
        {g["kalshi"] for g in gaps}
    p = {x["id"] for f in findings for x in f["legs"] if x["venue"] == "poly"} | \
        {g["poly"] for g in gaps}
    out = {}
    if k:
        for r in db.query("SELECT ticker, title, raw->>'yes_sub_title' AS sub, close_time"
                          " FROM kalshi_markets WHERE ticker = ANY(%s)", (list(k),)):
            sub = r["sub"] if r["sub"] and r["sub"].lower() not in ("yes", "no") \
                and r["sub"].lower() not in (r["title"] or "").lower() else ""
            out[("kalshi", r["ticker"])] = ((r["title"] or r["ticker"]) + (f" — {sub}" if sub else ""),
                                            r["close_time"])
    if p:
        for r in db.query("SELECT condition_id, question, end_date FROM poly_markets"
                          " WHERE condition_id = ANY(%s)", (list(p),)):
            out[("poly", r["condition_id"])] = (r["question"] or r["condition_id"], r["end_date"])
    return out


def choose(pairs, groups, ladders, rotate, cap=None, reserve=0.25):
    """What to price this round: ({venue: ids}, {venue: how many wait}, where
    each queue carries on next round).

    Two queues share each venue's `cap`: the pairs (soonest to close first)
    and the checks inside one venue (ladders and sets), which get at least
    `reserve` of it, so that pairs never shut them out. A queue that does not
    fit is taken in turn: the next round starts at the first one left out.
    A check is priced whole or not at all -- half a set proves nothing -- and
    one too big for the reserve only ever gets spare room: it must not hold
    the front of the queue, which would stop it turning."""
    cap = cap or MAX_LIVE
    queues = {"pairs": [(f"{p['kalshi_ticker']}:{p['condition_id']}",
                         {"kalshi": (p["kalshi_ticker"],), "poly": (p["condition_id"],)}) for p in pairs],
              "checks": sorted([(f"ladder:{v}:{a}:{b}", {v: (a, b)}) for v, a, b in ladders]
                               + [(f"set:{v}:{g}", {v: tuple(ids)}) for (v, g), ids in groups.items()],
                               key=lambda c: c[0])}
    want, everything, after = {"kalshi": set(), "poly": set()}, {"kalshi": set(), "poly": set()}, {}
    for q in queues.values():
        for _, need in q:
            for v, ids in need.items():
                everything[v].update(ids)

    def take(name, limit):
        q, left_out = queues[name], None
        start = next((i for i, (k, _) in enumerate(q) if k == rotate.get(name)), 0)
        for key, need in q[start:] + q[:start]:
            if all(len(want[v]) + sum(1 for i in set(ids) if i not in want[v]) <= limit
                   for v, ids in need.items()):
                for v, ids in need.items():
                    want[v].update(ids)
            elif left_out is None and (name == "pairs" or all(len(set(ids)) <= int(cap * reserve)
                                                            for ids in need.values())):
                left_out = key
        after.pop(name, None)
        if left_out is not None:
            after[name] = left_out

    take("checks", int(cap * reserve))
    take("pairs", cap)
    take("checks", cap)                         # whatever room the pairs left
    return want, {v: len(everything[v] - want[v]) for v in want}, after


def run_round(stop):
    started = time.time()
    # Every link not rejected; a link whose YES is Polymarket's second
    # outcome is priced as the complement of its first.
    # Both sides still open: a link outlives its markets by up to a day, and
    # those used to take most of the round. Soonest to close first.
    pairs = db.query("""SELECT l.kalshi_ticker, l.condition_id, l.settles, l.status,
                               CASE WHEN l.poly_index = 1 THEN 'complement' ELSE 'identical' END AS relation
                        FROM market_links l
                        JOIN kalshi_markets m ON m.ticker = l.kalshi_ticker
                        JOIN poly_markets p ON p.condition_id = l.condition_id
                        WHERE (l.status = 'confirmed' OR (l.status = 'auto' AND l.confidence >= 0.5))
                          AND m.close_time > now() AND p.closed IS NOT TRUE
                        ORDER BY m.close_time, l.kalshi_ticker, l.condition_id""")
    groups = set_groups()
    ladders = ladder_candidates()
    picked = time.time()
    old = _load_state()
    want, skipped, after = choose(pairs, groups, ladders, old.get("rotate") or {})
    if stop.is_set():
        return None
    quotes, problems = fresh(want["kalshi"], want["poly"], stop)
    priced = time.time()

    findings, gaps = [], []
    for p in pairs:
        k, q = quotes.get(("kalshi", p["kalshi_ticker"])), quotes.get(("poly", p["condition_id"]))
        if not (k and q and k["open"] and q["open"]):
            continue
        for f in cross(k, q, p["relation"]):
            if p["settles"] == "differs":
                f["note"] = ((f.get("note") + "; ") if f.get("note") else "") + \
                    "the two venues settle this from different sources"
            elif p["status"] != "confirmed":
                f.setdefault("unreviewed", True)
            findings.append(f)
        g = gap(k, q, p["relation"])
        if g is not None and g >= GAP_MIN:
            gaps.append({"kalshi": k["id"], "poly": q["id"], "relation": p["relation"], "gap": round(g, 4),
                         "k_bid": k["bid"], "k_ask": k["ask"], "p_bid": q["bid"], "p_ask": q["ask"]})
    for (venue, grp), ids in groups.items():
        qs = [quotes.get((venue, i)) for i in ids]
        if all(q is not None for q in qs):          # a set needs every outcome's price
            findings += sets(venue, grp, qs)
    for venue, a, b in ladders:
        findings += ladder(venue, quotes.get((venue, a)), quotes.get((venue, b)))

    gaps.sort(key=lambda g: -g["gap"])
    gaps = gaps[:50]
    names = titles(findings, gaps)
    for f in findings:
        for x in f["legs"]:
            x["title"], closes = names.get((x["venue"], x["id"]), (x["id"], None))
            x["closes"] = closes.isoformat() if closes else None
        ends = [x["closes"] for x in f["legs"] if x["closes"]]
        f["closes_at"] = max(ends) if ends else None
        f["yearly"] = yearly(f["edge_net"], f["cost"], f["closes_at"])
        f["title"] = f["legs"][0]["title"]
    for g in gaps:
        g["k_title"] = names.get(("kalshi", g["kalshi"]), (g["kalshi"],))[0]
        g["p_title"] = names.get(("poly", g["poly"]), (g["poly"],))[0]

    # What could still be a finding under the rules as they are now.
    possible = {f"cross:{p['kalshi_ticker']}:{p['condition_id']}" for p in pairs}
    possible |= {f"set_sell:{v}:{g}" for v, g in groups} | {f"set_buy:{v}:{g}" for v, g in groups}
    possible |= {f"ladder:{v}:{a}:{b}" for v, a, b in ladders}
    save(findings, possible, {i for _, i in quotes})
    state = {"round_at": now_utc().isoformat(), "round_seconds": round(time.time() - started),
             "problems": problems, "pairs": len(pairs), "sets_checked": len(groups),
             "ladders_checked": len(ladders), "skipped": skipped, "rotate": after,
             "pairs_priced": sum(1 for p in pairs if ("kalshi", p["kalshi_ticker"]) in quotes
                                 and ("poly", p["condition_id"]) in quotes),
             "sets_priced": sum(1 for (v, _), ids in groups.items() if all((v, i) in quotes for i in ids)),
             "ladders_priced": sum(1 for v, a, b in ladders if (v, a) in quotes and (v, b) in quotes),
             "quotes": {v: sum(1 for k in quotes if k[0] == v) for v in ("kalshi", "poly")},
             "findings": {kind: sum(1 for f in findings if f["kind"] == kind)
                          for kind in ("cross", "set_sell", "set_buy", "ladder")},
             # Not counting "adds to under 100%": it holds only if the list is complete.
             "after_fees": sum(1 for f in findings if f["edge_net"] > 0 and f["kind"] != "set_buy"
                               and not f.get("note")),
             "gaps": gaps}
    state["pairs_at"] = old.get("pairs_at")
    _write_state(state)
    log.info("round: priced %s of %s pairs, %s of %s sets, %s of %s ladders; %s findings (%s after fees), %s gaps;"
             " %.0fs (candidates %.0fs, prices of %s Kalshi + %s Polymarket markets %.0fs)%s",
             f"{state['pairs_priced']:,}", f"{len(pairs):,}", f"{state['sets_priced']:,}", f"{len(groups):,}",
             f"{state['ladders_priced']:,}", f"{len(ladders):,}", len(findings),
             state["after_fees"], len(gaps), time.time() - started, picked - started,
             f"{len(want['kalshi']):,}", f"{len(want['poly']):,}", priced - picked,
             ("; " + "; ".join(problems)) if problems else "")
    return state


def save(findings, possible, priced):
    """Store this round's findings and end the ones that are gone: an open
    finding ends when it is no longer one the rules allow (`possible`, by
    key without the direction), or when every market in it was priced this
    round and it did not come up again. One whose prices could not be read
    stays as it was."""
    keys = [f["key"] for f in findings]
    with db.connection() as conn:
        with conn.cursor() as cur:
            for f in findings:
                cur.execute("""
                    INSERT INTO scan_findings (kind, key, title, legs, cost, payout, edge, edge_net,
                                               best_edge_net, size, closes_at, note, relation, yearly)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (key) WHERE ended_at IS NULL DO UPDATE SET
                        title = EXCLUDED.title, legs = EXCLUDED.legs, cost = EXCLUDED.cost,
                        payout = EXCLUDED.payout, edge = EXCLUDED.edge, edge_net = EXCLUDED.edge_net,
                        best_edge_net = GREATEST(scan_findings.best_edge_net, EXCLUDED.edge_net),
                        size = EXCLUDED.size, closes_at = EXCLUDED.closes_at, note = EXCLUDED.note,
                        yearly = EXCLUDED.yearly,
                        last_seen = now()""",
                            (f["kind"], f["key"], f["title"], json.dumps(f["legs"]), f["cost"],
                             f["payout"], f["edge"], f["edge_net"], f["edge_net"], f["size"],
                             f["closes_at"], f.get("note"), f.get("relation"), f.get("yearly")))
            cur.execute("SELECT finding_id, kind, key, legs FROM scan_findings WHERE ended_at IS NULL"
                        " AND NOT (key = ANY(%s))", (keys,))
            gone = []
            for fid, kind, key, legs in cur.fetchall():
                base = key.rsplit(":", 1)[0] if kind == "cross" else key
                if base not in possible or all(x["id"] in priced for x in legs):
                    gone.append(fid)
            if gone:
                cur.execute("UPDATE scan_findings SET ended_at = now() WHERE finding_id = ANY(%s)", (gone,))
            cur.execute("DELETE FROM scan_findings WHERE ended_at < now() - %s * interval '1 day'",
                        (KEEP_DAYS,))


def _load_state():
    try:
        return json.loads(STATE.read_text())
    except (OSError, ValueError):
        return {}


def _write_state(state):
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, default=str))
    tmp.replace(STATE)


def main():
    parser = argparse.ArgumentParser(description="Price gaps and prices that do not add up.")
    parser.add_argument("--once", action="store_true", help="one pair search and one round, then exit")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s",
                        datefmt="%H:%M:%S")
    store.ensure_schema()
    ratelimit.DEFAULT = "scan"
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    last_pairs = 0.0
    log.info("scanner starting")
    import links
    import stake
    import stakelinks
    while not stop.is_set():
        try:
            if time.time() - last_pairs >= LINK_SECONDS:
                n = links.run(stop)
                if n is not None:
                    last_pairs = time.time()
                    state = _load_state()
                    state.update(pairs_at=now_utc().isoformat(), pairs=n)
                    _write_state(state)
                if stake.enabled():             # its links only: its odds are not scanned
                    try:
                        stakelinks.run()
                    except Exception as exc:
                        log.warning("stake links failed: %s: %s", type(exc).__name__, exc)
            if not stop.is_set():
                run_round(stop)
        except Exception as exc:
            log.warning("scan failed: %s: %s", type(exc).__name__, exc)
        if args.once:
            break
        stop.wait(ROUND_SECONDS)
    log.info("scanner stopped")


if __name__ == "__main__":
    main()
