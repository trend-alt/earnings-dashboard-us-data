#!/usr/bin/env python3
"""
Earnings DashBoard US data job: S&P 500 + Nasdaq-100 -> app-data.json (schema v1).

Sources (free, allowed for apps): Wikipedia constituent lists; SEC EDGAR
(company_tickers.json, submissions, companyfacts). No Yahoo / personal-use APIs.
SEC fair access: <=5 requests/second here, with a declared User-Agent.

Run:  python3 us_data.py              (daily run, uses cache/)
      python3 us_data.py --limit 10   (quick test)
      python3 us_data.py --full       (refetch every company's figures)
"""
from __future__ import annotations

import argparse, io, json, sys, threading, time, datetime as dt
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
CACHE = HERE / "cache"
OUT = HERE / "app-data.json"
ET = ZoneInfo("America/New_York")
SEC_UA = {"User-Agent": "EarningsDashBoardUS ad470956@gmail.com", "Accept-Encoding": "gzip, deflate"}
WIKI_UA = {"User-Agent": "EarningsDashBoardUS/1.0 (data job; ad470956@gmail.com)"}
REV_TAGS = ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet",
            "RevenuesNetOfInterestExpense", "RevenueFromContractWithCustomerIncludingAssessedTax"]
NET_TAGS = ["NetIncomeLoss", "ProfitLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"]

D = dt.date.fromisoformat


def et_today(now: dt.datetime | None = None) -> dt.date:
    return (now or dt.datetime.now(dt.timezone.utc)).astimezone(ET).date()


def sec_ticker(sym: str) -> str:
    return sym.strip().upper().replace(".", "-")


# ------------------------------------------------------------------ figures
def _durations(facts: dict, tag: str) -> dict:
    """{(start, end): val} for one tag, the latest-filed value winning."""
    rows = facts.get("facts", {}).get("us-gaap", {}).get(tag, {}).get("units", {}).get("USD", [])
    out = {}
    for r in sorted((r for r in rows if r.get("start") and r.get("end")), key=lambda r: r.get("filed", "")):
        out[(r["start"], r["end"])] = float(r["val"])
    return out


def _tag_quarters(per: dict) -> dict:
    days = lambda k: (D(k[1]) - D(k[0])).days
    q = {k[1]: v for k, v in per.items() if 80 <= days(k) <= 100}
    qspan = {k[1]: k for k in per if 80 <= days(k) <= 100}
    for (s, e), fy in per.items():
        if not 350 <= days((s, e)) <= 380 or e in q:
            continue
        ytd = [v for (s2, e2), v in per.items() if s2 == s and 260 <= days((s2, e2)) <= 285]
        if ytd:
            q[e] = fy - ytd[0]
            continue
        inside = [q[x] for x, (s2, _) in qspan.items() if s2 >= s and x < e]
        if len(inside) == 3:
            q[e] = fy - sum(inside)
    return q


def quarters_from_facts(facts: dict, tags: list[str]) -> dict[str, float]:
    """Quarter-end ISO -> value. Tag with the newest data leads; others fill older gaps."""
    per_tag = [t for t in (_tag_quarters(_durations(facts, tag)) for tag in tags) if t]
    per_tag.sort(key=lambda t: max(t), reverse=True)
    out: dict[str, float] = {}
    for t in per_tag:
        for end, v in t.items():
            if not any(abs((D(end) - D(x)).days) <= 10 for x in out):
                out[end] = v
    return dict(sorted(out.items()))


def history(facts: dict) -> list:
    """Last 8 quarters [[end, revenue, net income]] by revenue quarters (or net when no revenue)."""
    rev, net = quarters_from_facts(facts, REV_TAGS), quarters_from_facts(facts, NET_TAGS)
    near = lambda m, e: next((v for x, v in m.items() if abs((D(x) - D(e)).days) <= 10), None)
    ends: list[str] = []
    for e in sorted(set(rev) | set(net)):
        if ends and (D(e) - D(ends[-1])).days <= 10:
            continue
        ends.append(e)
    return [[e, near(rev, e), near(net, e)] for e in ends[-8:]]


# ------------------------------------------------------------------ dates
def result_dates(submissions: dict) -> list[str]:
    r = submissions.get("filings", {}).get("recent", {})
    ds = sorted({d for f, d, i in zip(r.get("form", []), r.get("filingDate", []), r.get("items", []))
                 if f in ("8-K", "8-K/A") and "2.02" in (i or "")})
    out: list[str] = []
    for d in ds:
        gap = (D(d) - D(out[-1])).days if out else 999
        if gap <= 7:            # duplicate / amendment: keep the first
            continue
        if gap < 30:            # pre-announcement then results: keep the results
            out[-1] = d
            continue
        out.append(d)
    return out


def estimate_next(dates: list[str], today: dt.date) -> str | None:
    """Same weekday a year after last year's matching report; None when unknown or overdue."""
    if len(dates) < 2:
        return None
    last = D(dates[-1])
    cands = [D(d) + dt.timedelta(days=364) for d in dates]
    cands = [c for c in cands if c > last + dt.timedelta(days=45) and c >= today]
    if not cands:
        return None
    nxt = min(cands)
    return nxt.isoformat() if (nxt - last).days <= 130 else None


# ------------------------------------------------------------------ output
ICB_TO_GICS = {"Technology": "Information Technology", "Telecommunications": "Communication Services",
               "Basic Materials": "Materials"}


def build(universe: list, recs: dict, generated: str) -> dict:
    stocks = []
    for it in universe:
        r = recs.get(it["sym"], {})
        stocks.append({"s": it["sym"], "n": it["name"],
                       "ind": ICB_TO_GICS.get(it.get("ind"), it.get("ind")), "next": r.get("next"),
                       "last": r.get("last"), "pl": "Net income", "q": r.get("q") or [], "src": "SEC"})
    stocks.sort(key=lambda s: (s["n"] or s["s"]).lower())
    return {"v": 1, "generated": generated, "est": True, "stocks": stocks}


def safe_to_publish(new: dict, old: dict | None) -> bool:
    up = lambda f: sum(1 for s in (f or {}).get("stocks", []) if s.get("next"))
    before = up(old)
    return before < 50 or up(new) >= before * 0.5


# ------------------------------------------------------------------ network
class Sec:
    def __init__(self, rate=5.0):
        import requests
        self.s = requests.Session(); self.s.headers.update(SEC_UA)
        self.gap, self.lock, self.next_at = 1.0 / rate, threading.Lock(), 0.0

    def get(self, url):
        for attempt in range(4):
            with self.lock:
                wait = self.next_at - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                self.next_at = time.monotonic() + self.gap
            r = self.s.get(url, timeout=60)
            if r.status_code == 404:
                return None
            if r.status_code in (429, 500, 502, 503) and attempt < 3:
                time.sleep(5 * (attempt + 1)); continue
            r.raise_for_status()
            return r.json()


def load_universe(sec: Sec) -> list:
    import pandas as pd, requests
    def table(url, col):
        html = requests.get(url, headers=WIKI_UA, timeout=30).text
        for t in pd.read_html(io.StringIO(html)):
            if col in t.columns and len(t) > 90:
                return t
        raise RuntimeError(f"no table with {col} at {url}")
    sp = table("https://en.wikipedia.org/wiki/List_of_S%26P_500_companies", "Symbol")
    nq = table("https://en.wikipedia.org/wiki/List_of_NASDAQ-100_companies", "Ticker")
    seccol = "GICS Sector"
    rows = [(s, n, i) for s, n, i in zip(sp["Symbol"], sp["Security"], sp[seccol])]
    nqname = "Company" if "Company" in nq.columns else nq.columns[0]
    icb = next((c for c in nq.columns if str(c).startswith("ICB Industry")), None)
    nqind = nq[seccol] if seccol in nq.columns else nq[icb] if icb else [None] * len(nq)
    rows += [(s, n, i) for s, n, i in zip(nq["Ticker"], nq[nqname], nqind)]
    tick = sec.get("https://www.sec.gov/files/company_tickers.json")
    cik = {v["ticker"].upper(): v["cik_str"] for v in tick.values()}
    out, seen = [], set()
    for s, n, i in rows:
        s = str(s).strip().upper()
        if s in seen:
            continue
        seen.add(s)
        c = cik.get(sec_ticker(s))
        if c is None:
            print(f"  no SEC CIK for {s}, skipped"); continue
        out.append({"sym": s, "name": str(n).strip(), "ind": i if isinstance(i, str) else None, "cik": c})
    if len(out) < 400:
        raise RuntimeError(f"universe too small ({len(out)})")
    return out


def fetch_one(sec: Sec, it: dict, old: dict, today: dt.date, full: bool) -> dict:
    cik = f"{it['cik']:010d}"
    subm = sec.get(f"https://data.sec.gov/submissions/CIK{cik}.json") or {}
    dates = result_dates(subm)
    rec = dict(old or {})
    rec["last"] = dates[-1] if dates else rec.get("last")
    rec["next"] = estimate_next(dates, today)
    q = rec.get("q") or []
    fresh_report = rec["last"] and (today - D(rec["last"])).days <= 60 and \
        (not q or (D(rec["last"]) - D(q[-1][0])).days > 15)
    stale = not rec.get("checked") or (today - D(rec["checked"])).days >= 30
    if full or not q or fresh_report or stale:
        facts = sec.get(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json")
        if facts:
            h = history(facts)
            if h:
                rec["q"] = h
        rec["checked"] = today.isoformat()
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args()
    CACHE.mkdir(exist_ok=True)
    today = et_today()
    sec = Sec()
    uf = CACHE / "universe.json"
    if uf.exists() and (today - D(json.loads(uf.read_text())["asof"])).days < 7:
        uni = json.loads(uf.read_text())["list"]
    else:
        try:
            uni = load_universe(sec)
            uf.write_text(json.dumps({"asof": today.isoformat(), "list": uni}, indent=1))
        except Exception as e:
            if not uf.exists():
                sys.exit(f"Could not load the company list: {e}")
            print(f"  company list refresh failed ({e}); using the cached one")
            uni = json.loads(uf.read_text())["list"]
    if a.limit:
        uni = uni[: a.limit]
    cf = CACHE / "records.json"
    cache = json.loads(cf.read_text()) if cf.exists() else {}
    print(f"Fetching {len(uni)} companies from SEC …")
    recs, done = {}, 0
    with ThreadPoolExecutor(a.workers) as ex:
        futs = {ex.submit(fetch_one, sec, it, cache.get(it["sym"]), today, a.full): it for it in uni}
        for f in as_completed(futs):
            it = futs[f]
            try:
                recs[it["sym"]] = f.result()
            except Exception as e:
                recs[it["sym"]] = dict(cache.get(it["sym"], {}), err=str(e)[:120])
            done += 1
            if done % 50 == 0:
                print(f"  {done}/{len(uni)}")
    cf.write_text(json.dumps({**cache, **recs}, indent=1))
    now = dt.datetime.now(ET)
    off = now.strftime("%z"); gen = now.strftime("%Y-%m-%dT%H:%M") + off[:3] + ":" + off[3:]
    new = build(uni, recs, gen)
    old = json.loads(OUT.read_text()) if OUT.exists() else None
    if not a.limit and not safe_to_publish(new, old):
        sys.exit("Upcoming dates dropped sharply vs the last file (data source problem?). Not publishing.")
    OUT.write_text(json.dumps(new, separators=(",", ":")))
    n_next = sum(1 for s in new["stocks"] if s["next"]); n_q = sum(1 for s in new["stocks"] if s["q"])
    print(f"Done. {len(new['stocks'])} companies, {n_q} with figures, {n_next} with an estimated date -> {OUT}")


if __name__ == "__main__":
    main()
