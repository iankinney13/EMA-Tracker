#!/usr/bin/env python3
"""EMA signal tracker: the hourly job.

Each run it downloads the finished hourly candles it has not seen yet from
Coinbase, applies the trading rules, and writes:
  data/state.json   what it needs to remember between runs
  data/chart.json   the last 30 days of price and lines, for the dashboard charts
  data/ledger.json  the paper-trade record (only ever added to)
  docs/data.json    everything the dashboard page shows
It never places orders.

Rules
  Fast line  = 200 EMA of 1-hour closes.   Slow line = 200 EMA of 4-hour closes.
  Buy   when a 4-hour candle closes above both lines, the fast line is above
        the slow line, and the close is at least X% above the fast line.
  Sell  when a 1-hour candle closes below both lines and the fast line is
        below the slow line.
  Profit lock: once a trade has been up Y%, sell on the first 4-hour close
        below both lines, then wait for the fast line to cross back above the
        slow line before buying again.
  Paper trades are filled at the open of the hour after the signal.
"""
import json, os, sys, time, urllib.request, urllib.error
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HOUR = 3600
HISTORY_START = int(datetime(2024, 7, 1, tzinfo=timezone.utc).timestamp())
ENGINE = 1            # raise this number to make every coin rebuild from scratch
ALPHA = 2 / 201       # smoothing for a 200-period EMA
WARMUP_4H_BARS = 200  # no signals until the slow line has this much history
CHART_POINTS = 180    # 30 days of 4-hour points
ALERT_WINDOW = 6 * HOUR
KEEP_TRADES = 5
PAUSE = float(os.environ.get("EMA_PAUSE", "0.12"))
API = "https://api.exchange.coinbase.com/products/{pid}/candles?granularity=3600&start={a}&end={b}"


class NotFound(Exception):
    pass


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def http_get(url):
    last = None
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ema-tracker", "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise NotFound()
            last = e
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # network trouble: try again
            last = e
        time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"Coinbase request failed: {last}")


def fetch_candles(pid, frm, end):
    """Finished hourly candles with frm <= start time < end, oldest first, as (time, open, close)."""
    out = {}
    a = frm
    while a < end:
        b = min(a + 290 * HOUR, end)
        for row in http_get(API.format(pid=pid, a=iso(a), b=iso(b))):
            t = int(row[0])
            if frm <= t < end:
                out[t] = (t, float(row[3]), float(row[4]))
        a = b
        time.sleep(PAUSE)
    return [out[t] for t in sorted(out)]


# ---------------------------------------------------------------- rules engine

def new_coin(rules_key):
    return {"engine": ENGINE, "rules": rules_key, "last_t": 0, "close": None, "fast": None, "slow": None, "n4": 0,
            "bucket": None, "bclose": 0.0, "applied": True, "prev_up": None, "pos": None, "pending": None,
            "blocked": False, "trades": [], "events": [], "error": None}


def _apply_slow(s):
    s["slow"] = s["bclose"] if s["slow"] is None else s["slow"] + ALPHA * (s["bclose"] - s["slow"])
    s["n4"] += 1
    s["applied"] = True


def step(s, t, o, c, strength, lock, chart=None):
    """Feed one finished hourly candle (start time t, open o, close c). Returns what happened."""
    out = []
    p = s["pending"]
    if p:  # yesterday's signal is filled at this candle's open
        if p["type"] == "BUY":
            s["pos"] = {"sig_t": p["t"], "sig_price": p["price"], "t": t, "price": o, "hi": o}
            out.append({"type": "BUY_FILL", "t": t, "price": o, "sig_t": p["t"]})
        elif s["pos"]:
            q = s["pos"]
            s["trades"].append({"buy_sig_t": q["sig_t"], "buy_t": q["t"], "buy": q["price"], "sell_sig_t": p["t"],
                                "sell_t": t, "sell": o, "reason": p["reason"]})
            s["trades"] = s["trades"][-KEEP_TRADES:]
            s["pos"] = None
            out.append({"type": "SELL_FILL", "t": t, "price": o, "sig_t": p["t"]})
        s["pending"] = None

    # slow line: one update per 4-hour block (blocks start at 00, 04, 08 ... UTC)
    b = t // (4 * HOUR)
    if s["bucket"] is not None and b != s["bucket"] and not s["applied"]:
        _apply_slow(s)
    s["bucket"], s["bclose"], s["applied"] = b, c, False
    is4 = t % (4 * HOUR) == 3 * HOUR
    if is4:
        _apply_slow(s)
    s["fast"] = c if s["fast"] is None else s["fast"] + ALPHA * (c - s["fast"])
    s["last_t"], s["close"] = t, c
    if s["slow"] is None:
        return out

    f, sl = s["fast"], s["slow"]
    up = f > sl
    above = c > f and c > sl
    below = c < f and c < sl
    cross = up and s["prev_up"] is False
    s["prev_up"] = up
    if is4 and chart is not None:
        chart.append([t + HOUR, c, f, sl])
        del chart[:-CHART_POINTS]
    if s["n4"] < WARMUP_4H_BARS:
        return out

    when = t + HOUR  # the moment this candle closed
    if s["pos"]:
        q = s["pos"]
        if c > q["hi"]:
            q["hi"] = c
        reason = None
        if (not up) and below:
            reason = "lines crossed down"
        elif is4 and below and q["hi"] >= q["price"] * (1 + lock):
            reason = "profit lock"
            s["blocked"] = True
        if reason:
            s["pending"] = {"type": "SELL", "t": when, "price": c, "reason": reason}
    else:
        if s["blocked"] and cross:
            s["blocked"] = False
        if (not s["blocked"]) and is4 and up and above and c >= f * (1 + strength):
            s["pending"] = {"type": "BUY", "t": when, "price": c, "reason": "strong 4hr close above both lines"}
    if s["pending"]:
        ev = dict(s["pending"])
        s["events"] = (s["events"] + [ev])[-10:]
        out.append(ev)
    return out


# ---------------------------------------------------------------- bookkeeping

def load(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def save(path, obj, compact=True):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, separators=(",", ":") if compact else None, indent=None if compact else 1)
    os.replace(tmp, path)


def record(ledger, coin, ev):
    """Keep the paper-trade record in step with what the rules just did."""
    trades = ledger["trades"]
    open_ = next((x for x in trades if x["coin"] == coin and x["status"] == "open"), None)
    if ev["type"] == "BUY" and not open_:
        trades.append({"coin": coin, "status": "open", "buy_sig_t": ev["t"], "buy_sig_price": ev["price"],
                       "buy_t": None, "buy": None, "sell_sig_t": None, "sell_sig_price": None, "sell_t": None,
                       "sell": None, "reason": None})
    elif open_ and ev["type"] == "BUY_FILL" and open_["buy"] is None and ev["sig_t"] == open_["buy_sig_t"]:
        open_["buy_t"], open_["buy"] = ev["t"], ev["price"]
    elif open_ and ev["type"] == "SELL":
        open_["sell_sig_t"], open_["sell_sig_price"], open_["reason"] = ev["t"], ev["price"], ev["reason"]
    elif open_ and ev["type"] == "SELL_FILL":
        open_["sell_t"], open_["sell"], open_["status"] = ev["t"], ev["price"], "closed"


def describe(name, s, strength, lock):
    """Turn a coin's raw state into what the dashboard shows."""
    d = {"coin": name, "error": s.get("error"), "price": s["close"], "fast": s["fast"], "slow": s["slow"],
         "last_t": s["last_t"], "status": "error" if s.get("error") else "warming", "events": s["events"][-3:],
         "last_trades": s["trades"][-3:]}
    if s.get("error") and s["close"] is None:
        return d
    if s["slow"] is None or s["n4"] < WARMUP_4H_BARS:
        d["status"] = "warming"
        d["bars_needed"] = WARMUP_4H_BARS - s["n4"]
        return d
    c, f, sl = s["close"], s["fast"], s["slow"]
    up = f > sl
    d.update(up=up, above=c > f and c > sl, below=c < f and c < sl, gap_pct=(f / sl - 1) * 100)
    p = s["pending"]
    if s["pos"]:
        q = s["pos"]
        armed = q["hi"] >= q["price"] * (1 + lock)
        d["trade"] = {"buy_t": q["t"], "buy": q["price"], "hi": q["hi"], "lock_armed": armed,
                      "lock_arms_at": q["price"] * (1 + lock), "result_pct": (c / q["price"] - 1) * 100}
        d["sell_below"] = min(f, sl)
        d["status"] = "sell_signal" if p else "in_trade"
    elif p:
        d["status"] = "buy_signal"
    elif not up:
        d["status"] = "waiting"       # fast line is below slow line
    elif s["blocked"]:
        d["status"] = "resting"       # sold on the profit lock; needs a fresh cross
    else:
        d["status"] = "ready"         # lines are right; needs a strong enough 4hr close
        d["buy_above"] = f * (1 + strength)
        d["to_buy_pct"] = (d["buy_above"] / c - 1) * 100
    if p:
        d["signal"] = p
    if s.get("error"):
        d["stale"] = True
    return d


def main():
    cfg = load(os.path.join(ROOT, "config.json"), None)
    if not cfg:
        sys.exit("config.json is missing or is not valid JSON")
    coins = [str(c).strip().upper().replace("-USD", "") for c in cfg.get("coins", []) if str(c).strip()]
    coins = list(dict.fromkeys(coins))
    strength = float(cfg["rules"]["buy_min_percent_above_fast_line"]) / 100
    lock = float(cfg["rules"]["profit_lock_after_percent_gain"]) / 100
    rules_key = f"{strength:.4f}/{lock:.4f}"
    now = int(os.environ.get("EMA_NOW") or time.time())
    end = now // HOUR * HOUR  # only candles that have finished

    P = lambda *a: os.path.join(ROOT, *a)
    state = load(P("data", "state.json"), {"start": now, "added": {}, "coins": {}})
    charts = load(P("data", "chart.json"), {})
    ledger = load(P("data", "ledger.json"), {"trades": []})
    alerts, failed = [], 0

    for name in coins:
        s = state["coins"].get(name)
        rebuilt_rules = bool(s) and (s.get("engine") != ENGINE or s.get("rules") != rules_key)
        if not s or rebuilt_rules:
            s = new_coin(rules_key)
            charts[name] = []
        state["coins"][name] = s
        state["added"].setdefault(name, now)
        chart = charts.setdefault(name, [])
        frm = s["last_t"] + HOUR if s["last_t"] else HISTORY_START
        try:
            candles = fetch_candles(name + "-USD", frm, end)
        except NotFound:
            s["error"] = "not found on Coinbase"
            continue
        except Exception as e:
            s["error"] = str(e)[:160]
            failed += 1
            print(f"{name}: {e}", file=sys.stderr)
            continue
        s["error"] = None
        for t, o, c in candles:
            if t <= s["last_t"]:
                continue
            for ev in step(s, t, o, c, strength, lock, chart):
                live = ev.get("sig_t", ev["t"]) >= state["added"][name] and not rebuilt_rules
                if live:
                    record(ledger, name, ev)
                    if ev["type"] in ("BUY", "SELL") and ev["t"] >= end - ALERT_WINDOW:
                        alerts.append((name, ev))
        if rebuilt_rules:  # the rules changed: an open paper trade may no longer match
            for x in ledger["trades"]:
                if x["coin"] == name and x["status"] == "open" and not s["pos"] and not s["pending"]:
                    x.update(status="closed", sell_t=s["last_t"], sell=s["close"], sell_sig_t=s["last_t"],
                             sell_sig_price=s["close"], reason="rules changed")
        print(f"{name}: {len(candles)} new candles, through {iso(s['last_t']) if s['last_t'] else 'nothing'}")

    for name in [n for n in state["coins"] if n not in coins]:  # coins taken off the list
        s = state["coins"].pop(name)
        state["added"].pop(name, None)
        charts.pop(name, None)
        for x in ledger["trades"]:
            if x["coin"] == name and x["status"] == "open":
                x.update(status="closed", sell_t=s["last_t"], sell=s["close"], sell_sig_t=s["last_t"],
                         sell_sig_price=s["close"], reason="coin removed from list")
                if x["buy"] is None:
                    x["buy_t"], x["buy"] = x["buy_sig_t"], x["buy_sig_price"]

    save(P("data", "state.json"), state)
    save(P("data", "chart.json"), {k: [[p[0]] + [float(f"{v:.6g}") for v in p[1:]] for p in pts] for k, pts in charts.items()})
    save(P("data", "ledger.json"), ledger, compact=False)

    view = {"generated": now, "data_through": end, "tracking_since": state["start"], "added": state["added"],
            "stake": float(cfg.get("stake_usd", 100)), "fee_pct": float(cfg.get("fee_percent_per_side", 0.9)),
            "strength_pct": strength * 100, "lock_pct": lock * 100,
            "coins": [dict(describe(n, state["coins"][n], strength, lock), chart=charts.get(n, [])) for n in coins],
            "ledger": ledger["trades"]}
    save(P("docs", "data.json"), view)

    for f in ("alert_title.txt", "alert_body.md"):
        if os.path.exists(P(f)):
            os.remove(P(f))
    if alerts:
        repo = os.environ.get("GITHUB_REPOSITORY", "")
        link = f"https://{repo.split('/')[0]}.github.io/{repo.split('/')[1]}/" if "/" in repo else ""
        title = ", ".join(f"{ev['type']} {n}" for n, ev in alerts)
        lines = [f"- **{ev['type']} {n}** at {ev['price']:.6g} ({ev['reason']}), candle closed {iso(ev['t'])}" for n, ev in alerts]
        body = "\n".join(lines) + "\n\nThe paper trade is filled at the next hour's opening price. No real order was placed."
        if link:
            body += f"\n\nDashboard: {link}"
        with open(P("alert_title.txt"), "w") as f:
            f.write("EMA signal: " + title)
        with open(P("alert_body.md"), "w") as f:
            f.write(body + "\n")
    if coins and failed == len(coins):
        sys.exit("Could not reach Coinbase for any coin this run")


if __name__ == "__main__":
    main()
