#!/usr/bin/env python3
"""
SMC + Pure Price Action scanner  |  Twelve Data (free) + Telegram + SQLite + static dashboard
Run every 15 min:  1,16,31,46 * * * * /usr/bin/python3 /path/smc_scanner.py
Env vars: TWELVE_DATA_KEY, TG_TOKEN, TG_CHAT
pip install pandas numpy requests
"""
import os, sqlite3, time, json, math, requests
import pandas as pd
from datetime import datetime, timedelta, timezone

# ---------------- settings ----------------
SYMBOLS = ["EUR/USD", "GBP/USD", "USD/JPY", "GBP/JPY"]  # XAU/USD paused: -0.83R/trade, negative in both halves of the backtest
DAILY_CREDIT_LIMIT = 780
REQUIRE = "both"            # "both" = SMC + PriceAction must agree | "either"
TP_R = (3.0, 4.5, 6.0)      # 3 targets, first one = 1:3 minimum
MAX_RISK_ATR1H = 1.0        # skip trades whose stop is too wide (backtest: >1.2 ATR = bad)
MIN_RISK_ATR1H = 0.25       # skip trades whose stop is tiny (noise-level stops lose)
NEWS_BEFORE, NEWS_AFTER = 60, 30   # minutes
DEDUP_HOURS = 4
DB, PAGE = "trading.db", "docs/index.html"
# --- virtual (paper) account ---
PAPER_START = float(os.environ.get("PAPER_START", "1000"))  # starting balance in $
RISK_PCT = 1.0                 # % of balance risked per trade
TP_SPLIT = (0.4, 0.3, 0.3)     # share of the position closed at TP1 / TP2 / TP3 (stop -> entry after TP1)
COST_R = 0.05                  # spread+commission estimate per trade, in R
PENDING_EXPIRE_BARS = 32       # cancel an unfilled entry order after 32 x 15m = 8 hours
KEY = os.environ.get("TWELVE_DATA_KEY", "")
TG_TOKEN, TG_CHAT = os.environ.get("TG_TOKEN", ""), os.environ.get("TG_CHAT", "")
NOW = datetime.now(timezone.utc)

# ---------------- storage ----------------
def init():
    os.makedirs("docs", exist_ok=True)
    db = sqlite3.connect(DB)
    db.executescript("""
    CREATE TABLE IF NOT EXISTS candles(symbol TEXT, ts TEXT, open REAL, high REAL, low REAL, close REAL, PRIMARY KEY(symbol,ts));
    CREATE TABLE IF NOT EXISTS signals(ts TEXT, symbol TEXT, direction TEXT, tf TEXT, entry REAL, sl REAL, tp1 REAL, tp2 REAL, tp3 REAL, note TEXT, strategy TEXT);
    CREATE TABLE IF NOT EXISTS scans(ts TEXT, symbol TEXT, status TEXT, note TEXT);
    CREATE TABLE IF NOT EXISTS credits(day TEXT PRIMARY KEY, used INTEGER);
    CREATE TABLE IF NOT EXISTS account(id INTEGER PRIMARY KEY, balance REAL, initial REAL);
    CREATE TABLE IF NOT EXISTS deposits(id TEXT PRIMARY KEY, amount REAL, ts TEXT);
    CREATE TABLE IF NOT EXISTS trades(id INTEGER PRIMARY KEY AUTOINCREMENT, opened TEXT, symbol TEXT, strategy TEXT,
      direction TEXT, tf TEXT, entry REAL, sl REAL, sl0 REAL, tp1 REAL, tp2 REAL, tp3 REAL, risk_usd REAL,
      status TEXT, fill_ts TEXT, last_ts TEXT, close_ts TEXT, remaining REAL, realized_r REAL, stage INTEGER,
      bars INTEGER, float_r REAL, last_price REAL, r_total REAL, pnl_usd REAL, result TEXT);
    """)
    # one-time cleanup: the data provider also sends fake quiet weekend candles that distort ATR/structure
    db.execute("""DELETE FROM candles WHERE strftime('%w',ts)='6'
        OR (strftime('%w',ts)='5' AND CAST(strftime('%H',ts) AS INTEGER)>=22)
        OR (strftime('%w',ts)='0' AND CAST(strftime('%H',ts) AS INTEGER)<22)""")
    db.commit()
    try:
        db.execute("ALTER TABLE signals ADD COLUMN strategy TEXT")
    except Exception:
        pass
    return db

def credits_used(db):
    r = db.execute("SELECT used FROM credits WHERE day=?", (NOW.strftime("%Y-%m-%d"),)).fetchone()
    return r[0] if r else 0

def add_credit(db):
    db.execute("INSERT INTO credits VALUES(?,1) ON CONFLICT(day) DO UPDATE SET used=used+1", (NOW.strftime("%Y-%m-%d"),))

def log(db, sym, status, note=""):
    db.execute("INSERT INTO scans VALUES(?,?,?,?)", (NOW.strftime("%Y-%m-%d %H:%M"), sym, status, note))
    db.commit()

# ---------------- data (Twelve Data) ----------------
def fetch_new(db, sym):
    """Fetch only the missing 15m candles (1 credit per call, whatever the size)."""
    r = db.execute("SELECT MAX(ts) FROM candles WHERE symbol=?", (sym,)).fetchone()[0]
    if r:
        gap = (NOW.replace(tzinfo=None) - datetime.fromisoformat(r)).total_seconds() / 900
        size = min(5000, max(3, math.ceil(gap) + 2))
    else:
        size = 5000  # bootstrap history once (enough for 4H structure)
    j = requests.get("https://api.twelvedata.com/time_series", timeout=30, params=dict(
        symbol=sym, interval="15min", outputsize=size, order="asc", timezone="UTC", apikey=KEY)).json()
    add_credit(db)
    if j.get("status") == "error" or "values" not in j:
        raise RuntimeError(j.get("message", "bad response"))
    limit = NOW.replace(tzinfo=None) - timedelta(minutes=15)
    rows = [(sym, v["datetime"], float(v["open"]), float(v["high"]), float(v["low"]), float(v["close"]))
            for v in j["values"] if datetime.fromisoformat(v["datetime"]) <= limit
            and not closed_at(datetime.fromisoformat(v["datetime"]))]  # closed candles, market hours only
    db.executemany("INSERT OR REPLACE INTO candles VALUES(?,?,?,?,?,?)", rows)
    db.commit()

def load(db, sym):
    df = pd.read_sql("SELECT ts,open,high,low,close FROM candles WHERE symbol=? ORDER BY ts", db,
                     params=[sym], parse_dates=["ts"]).set_index("ts")
    d = {"15min": df}
    for k in ("30min", "1h", "4h"):
        x = df.resample(k).agg({"open": "first", "high": "max", "low": "min", "close": "last"}).dropna()
        d[k] = x[x.index + pd.Timedelta(k) <= df.index[-1] + pd.Timedelta("15min")]  # complete bars only
    return d

# ---------------- news (Forex Factory, high impact) ----------------
def get_events():
    f = "events.json"
    if not os.path.exists(f) or time.time() - os.path.getmtime(f) > 3 * 3600:
        try:
            r = requests.get("https://nfs.faireconomy.media/ff_calendar_thisweek.json", timeout=20)
            r.raise_for_status()
            open(f, "w").write(r.text)
        except Exception:
            pass
    try:
        return [e for e in json.load(open(f)) if e.get("impact") == "High"]
    except Exception:
        return None

def news_block(sym, events):
    if events is None:
        return "news calendar unavailable"
    cur = {c for c in sym.split("/")}
    if "XAU" in cur: cur.add("USD")
    for e in events:
        if e.get("country") in cur:
            t = datetime.fromisoformat(e["date"]).astimezone(timezone.utc)
            if t - timedelta(minutes=NEWS_BEFORE) <= NOW <= t + timedelta(minutes=NEWS_AFTER):
                return f'{e["country"]} {e["title"]} @ {t:%H:%M} UTC'
    return None

def closed_at(dt):
    wd, h = dt.weekday(), dt.hour
    return wd == 5 or (wd == 4 and h >= 22) or (wd == 6 and h < 22)

def market_closed():
    return closed_at(NOW)

# ---------------- strategy helpers ----------------
def atr(df, n=14):
    pc = df.close.shift()
    tr = pd.concat([df.high - df.low, (df.high - pc).abs(), (df.low - pc).abs()], axis=1).max(axis=1)
    return tr.rolling(n).mean().iloc[-1]

def flip(df):  # mirror prices so every "short" is analysed as a "long"
    return pd.DataFrame({"open": -df.open, "high": -df.low, "low": -df.high, "close": -df.close}, index=df.index)

def swings(df, n=2):
    h, l = df.high.values, df.low.values
    sh, sl = [], []
    for i in range(n, len(df) - n):
        if h[i] == h[i - n:i + n + 1].max(): sh.append((i, h[i]))
        if l[i] == l[i - n:i + n + 1].min(): sl.append((i, l[i]))
    return sh, sl

def bias(df):
    sh, sl = swings(df.tail(150))
    if len(sh) < 2 or len(sl) < 2: return 0
    if sh[-1][1] > sh[-2][1] and sl[-1][1] > sl[-2][1]: return 1
    if sh[-1][1] < sh[-2][1] and sl[-1][1] < sl[-2][1]: return -1
    return 0

def smc_long(df, a):
    """Liquidity sweep of a swing low -> CHoCH/BOS up -> entry at order block 50%."""
    df = df.tail(120).reset_index(drop=True)
    sh, sl = swings(df)
    o, h, l, c = (df[x].values for x in ("open", "high", "low", "close"))
    last = len(df) - 1
    for s, p in reversed(sl):
        if s < last - 40: break
        for j in range(s + 1, last - 1):
            if l[j] < p and c[j] > p:                       # sweep
                lh = h[s:j + 1].max()
                for k in range(j + 1, last + 1):
                    if c[k] > lh and k >= last - 6:         # structure shift (fresh)
                        ob = [i for i in range(j, k) if c[i] < o[i]]
                        if not ob: continue
                        i = ob[-1]
                        entry = (h[i] + l[i]) / 2
                        stop = min(l[j:k + 1].min(), l[i]) - 0.1 * a
                        if l[k + 1:].size and l[k + 1:].min() <= entry: continue   # already mitigated
                        if c[last] <= entry: continue
                        return entry, stop
                break
    return None

def pa_long(df, h1, a):
    """Pin bar / bullish engulfing on a 1H support level."""
    df = df.tail(10).reset_index(drop=True)
    _, sl1 = swings(h1.tail(150).reset_index(drop=True))
    levels = [p for _, p in sl1]
    o, h, l, c = df.iloc[-1][["open", "high", "low", "close"]]
    pv = df.iloc[-2]
    rng, body = h - l, abs(c - o)
    if rng <= 0: return None
    wick = min(o, c) - l
    pin = wick >= 2 * body and wick >= 0.6 * rng
    engulf = pv.close < pv.open and c > o and c >= pv.open and o <= pv.close
    if not (pin or engulf): return None
    lo = min(l, pv.low) if engulf else l
    if not any(lo - 0.3 * a <= x <= h for x in levels): return None
    return c, lo - 0.1 * a

def analyze(d):
    """Run SMC and Price Action separately. Returns (list_of_signals, status)."""
    b4, b1 = bias(d["4h"]), bias(d["1h"])
    if b4 == 0 or b4 != b1: return [], "no 4H/1H bias agreement"
    sign = b4
    X = (lambda x: x) if sign == 1 else flip
    a1 = atr(d["1h"])
    found = {}
    for tf in ("30min", "15min"):
        a = atr(d[tf])
        s_ = smc_long(X(d[tf]), a)
        p_ = pa_long(X(d[tf]), X(d["1h"]), a)
        for name, res in (("SMC", s_), ("PA", p_)):
            if not res or name in found: continue
            entry, stop = res
            risk = entry - stop
            if risk < MIN_RISK_ATR1H * a1 or risk > MAX_RISK_ATR1H * a1: continue
            tps = [entry + risk * m for m in TP_R]
            found[name] = dict(strategy=name, dir="BUY" if sign == 1 else "SELL", tf=tf,
                               entry=entry * sign, sl=stop * sign, tps=[t * sign for t in tps])
    out = list(found.values())
    if len(out) == 2:
        for o in out: o["note"] = "SMC+PA CONFLUENCE"
    else:
        for o in out: o["note"] = "single strategy"
    return out, ("signal" if out else f"bias {'UP' if sign == 1 else 'DOWN'}, no setup")

# ---------------- paper trading (virtual account) ----------------
def account(db):
    r = db.execute("SELECT balance FROM account WHERE id=1").fetchone()
    if r: return r[0]
    db.execute("INSERT INTO account VALUES(1,?,?)", (PAPER_START, PAPER_START)); db.commit()
    return PAPER_START

def apply_deposits(db):
    """deposit.txt lines: '<unique_id> <amount>'  e.g. 'd1 500' (each id is applied once)."""
    account(db)
    if not os.path.exists("deposit.txt"): return
    for line in open("deposit.txt", encoding="utf-8"):
        p = line.split()
        if len(p) != 2: continue
        try: amt = float(p[1])
        except ValueError: continue
        if db.execute("SELECT 1 FROM deposits WHERE id=?", (p[0],)).fetchone(): continue
        db.execute("INSERT INTO deposits VALUES(?,?,?)", (p[0], amt, NOW.strftime("%Y-%m-%d %H:%M")))
        db.execute("UPDATE account SET balance=balance+?, initial=initial+? WHERE id=1", (amt, amt))
        telegram(f"💰 إيداع تجريبي {amt}$ — الرصيد الجديد: {round(account(db), 2)}$")
    db.commit()

def retire_symbols(db):
    """Trades on symbols that are no longer scanned (e.g. paused XAU/USD) can't be updated: close them at the last price."""
    cur = db.cursor(); cur.row_factory = sqlite3.Row
    for row in cur.execute("SELECT * FROM trades WHERE status IN ('pending','open')").fetchall():
        t = dict(row)
        if t["symbol"] in SYMBOLS: continue
        if t["status"] == "pending":
            _cancel(db, t, "الزوج اتوقف"); continue
        s = 1 if t["direction"] == "BUY" else -1
        px = t.get("last_price") or t["entry"]
        t["realized_r"] += t["remaining"] * (px - t["entry"]) * s / abs(t["entry"] - t["sl0"])
        _finish(db, t, "اتقفلت عند إيقاف الزوج")
    db.commit()

def open_paper(db, sym, sig, dg):
    if db.execute("SELECT 1 FROM trades WHERE symbol=? AND strategy=? AND status IN ('pending','open')",
                  (sym, sig["strategy"])).fetchone(): return
    last = db.execute("SELECT MAX(ts) FROM candles WHERE symbol=?", (sym,)).fetchone()[0]
    risk_usd = round(account(db) * RISK_PCT / 100, 2)
    e, s = round(sig["entry"], dg), round(sig["sl"], dg)
    t1, t2, t3 = [round(t, dg) for t in sig["tps"]]
    db.execute("""INSERT INTO trades(opened,symbol,strategy,direction,tf,entry,sl,sl0,tp1,tp2,tp3,risk_usd,
                  status,last_ts,remaining,realized_r,stage,bars)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'pending',?,1.0,0,0,0)""",
               (NOW.strftime("%Y-%m-%d %H:%M"), sym, sig["strategy"], sig["dir"], sig["tf"],
                e, s, s, t1, t2, t3, risk_usd, last))

def _save(db, t):
    keys = [k for k in t if k != "id"]
    db.execute(f"UPDATE trades SET {','.join(k + '=?' for k in keys)} WHERE id=?",
               [t[k] for k in keys] + [t["id"]])

def _finish(db, t, label):
    t["remaining"] = 0
    r_total = round(t["realized_r"] - COST_R, 3)
    pnl = round(r_total * t["risk_usd"], 2)
    db.execute("UPDATE account SET balance=balance+? WHERE id=1", (pnl,))
    t.update(status="closed", result=label, r_total=r_total, pnl_usd=pnl, close_ts=t["last_ts"], float_r=0)
    _save(db, t)
    bal = account(db)
    pct = round(pnl / (bal - pnl) * 100, 2) if bal - pnl else 0
    telegram(f"{'✅' if pnl > 0 else '❌'} [{t['strategy']}] {t['symbol']} {t['direction']} اتقفلت\n"
             f"النتيجة: {label}\nR: {r_total} | {pnl}$ ({pct}%)\nالرصيد: {round(bal, 2)}$")

def _cancel(db, t, reason):
    t.update(status="cancelled", result=reason, close_ts=t["last_ts"], float_r=0)
    _save(db, t)
    telegram(f"⚪ [{t['strategy']}] {t['symbol']} {t['direction']} — أمر الدخول اتلغى: {reason}")

def update_trades(db, sym):
    """Replay every new closed 15m candle on the virtual trades of this symbol."""
    cur = db.cursor(); cur.row_factory = sqlite3.Row
    for row in cur.execute("SELECT * FROM trades WHERE symbol=? AND status IN ('pending','open')", (sym,)).fetchall():
        t = dict(row)
        buy = t["direction"] == "BUY"; s = 1 if buy else -1
        risk = abs(t["entry"] - t["sl0"]); tps = [t["tp1"], t["tp2"], t["tp3"]]
        hit_sl = lambda h, l: (l <= t["sl"]) if buy else (h >= t["sl"])
        hit_tp = lambda x, h, l: (h >= x) if buy else (l <= x)
        candles = db.execute("SELECT ts,high,low,close FROM candles WHERE symbol=? AND ts>? ORDER BY ts",
                             (sym, t["last_ts"])).fetchall()
        for ts, h, l, c in candles:
            t["last_ts"], t["last_price"] = ts, c
            if t["status"] == "pending":
                t["bars"] += 1
                if hit_tp(tps[0], h, l):
                    _cancel(db, t, "فاتت الفرصة (وصل TP1 قبل الدخول)"); break
                if (l <= t["entry"]) if buy else (h >= t["entry"]):
                    t["status"], t["fill_ts"] = "open", ts
                    telegram(f"▶️ [{t['strategy']}] {t['symbol']} {t['direction']} اتفتحت عند {t['entry']}\n"
                             f"SL: {t['sl0']} | TP1: {t['tp1']} | TP2: {t['tp2']} | TP3: {t['tp3']}\n"
                             f"المخاطرة: {t['risk_usd']}$ ({RISK_PCT}%)")
                    if hit_sl(h, l):   # same candle touched the stop: assume the worst
                        t["realized_r"] -= t["remaining"]
                        _finish(db, t, "SL ❌"); break
                    continue
                if t["bars"] >= PENDING_EXPIRE_BARS:
                    _cancel(db, t, "انتهت صلاحية أمر الدخول"); break
                continue
            # open trade: stop first when stop and target are both inside one candle (conservative)
            if hit_sl(h, l):
                t["realized_r"] += t["remaining"] * (t["sl"] - t["entry"]) * s / risk
                _finish(db, t, "SL ❌" if t["stage"] == 0 else f"TP{t['stage']} ثم وقف عند الدخول ✅"); break
            while t["stage"] < 3 and hit_tp(tps[t["stage"]], h, l):
                i = t["stage"]
                t["realized_r"] += TP_SPLIT[i] * (tps[i] - t["entry"]) * s / risk
                t["remaining"] = round(t["remaining"] - TP_SPLIT[i], 6)
                t["stage"] = i + 1
                if i == 0: t["sl"] = t["entry"]
                telegram(f"🎯 [{t['strategy']}] {t['symbol']} وصل TP{i + 1} — اتقفل {int(TP_SPLIT[i] * 100)}% من الصفقة"
                         + ("، والستوب اتنقل لنقطة الدخول" if i == 0 else ""))
            if t["stage"] == 3:
                _finish(db, t, "TP3 🎯"); break
        if t["status"] == "open" and t.get("last_price") is not None:
            t["float_r"] = round(t["realized_r"] + t["remaining"] * (t["last_price"] - t["entry"]) * s / risk, 3)
        if t["status"] in ("open", "pending"):
            _save(db, t)
    db.commit()

# ---------------- alerts + dashboard ----------------
def telegram(text):
    if TG_TOKEN and TG_CHAT:
        requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                      json={"chat_id": TG_CHAT, "text": text}, timeout=20)

def _tbl(head, rows):
    return ("<div><table><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr>" +
            "".join("<tr>" + "".join(f"<td>{x}</td>" for x in r) + "</tr>" for r in rows) + "</table></div>")

def _col(v, suffix=""):
    c = "#0a8f3c" if v > 0 else "#d12c2c" if v < 0 else "inherit"
    return f'<span style="color:{c};font-weight:bold">{v:+}{suffix}</span>'

def render(db):
    cur = db.cursor(); cur.row_factory = sqlite3.Row
    bal = account(db)
    init_bal = db.execute("SELECT initial FROM account WHERE id=1").fetchone()[0]
    op = cur.execute("SELECT * FROM trades WHERE status IN ('open','pending') ORDER BY opened DESC").fetchall()
    cl = cur.execute("SELECT * FROM trades WHERE status='closed' ORDER BY close_ts DESC LIMIT 40").fetchall()
    float_usd = sum((r["float_r"] or 0) * r["risk_usd"] for r in op if r["status"] == "open")
    equity = bal + float_usd
    net = round(bal - init_bal, 2)
    net_pct = round(net / init_bal * 100, 2) if init_bal else 0
    n_open = sum(1 for r in op if r["status"] == "open")
    n_pend = len(op) - n_open
    n_closed = db.execute("SELECT COUNT(*) FROM trades WHERE status='closed'").fetchone()[0]

    scn = db.execute("SELECT symbol, MAX(ts), status, note FROM scans GROUP BY symbol").fetchall()
    sig = db.execute("SELECT * FROM signals ORDER BY ts DESC LIMIT 30").fetchall()
    sig_n = dict(db.execute("SELECT strategy, COUNT(*) FROM signals GROUP BY strategy").fetchall())
    perf = {r[0]: r for r in db.execute(
        "SELECT strategy, COUNT(*), SUM(CASE WHEN pnl_usd>0 THEN 1 ELSE 0 END), ROUND(SUM(r_total),2), "
        "ROUND(SUM(pnl_usd),2) FROM trades WHERE status='closed' GROUP BY strategy").fetchall()}
    stats = []
    for name in sorted(set(sig_n) | set(perf)):
        p = perf.get(name)
        n, w, sr, su = (p[1], p[2], p[3], p[4]) if p else (0, 0, 0, 0)
        stats.append([name or "-", sig_n.get(name, 0), n, f"{round(w / n * 100) if n else 0}%", _col(sr or 0), _col(su or 0, "$")])

    open_rows = []
    for r in op:
        if r["status"] == "open":
            fr = r["float_r"] or 0
            usd = round(fr * r["risk_usd"], 2)
            pct = round(usd / bal * 100, 2) if bal else 0
            state = "🟢 مفتوحة" + (f" (TP{r['stage']} ✓)" if r["stage"] else "")
            cells = [_col(fr, "R"), _col(usd, "$"), _col(pct, "%")]
        else:
            state, cells = "⏳ أمر معلّق", ["-", "-", "-"]
        open_rows.append([r["symbol"], r["strategy"], r["direction"], state, r["entry"], r["sl"],
                          r["tp1"], r["tp2"], r["tp3"]] + cells)
    closed_rows = [[r["close_ts"], r["symbol"], r["strategy"], r["direction"], r["result"], _col(r["r_total"], "R"),
                    _col(r["pnl_usd"], "$"), _col(round(r["pnl_usd"] / bal * 100, 2) if bal else 0, "%")] for r in cl]

    html = ('<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            '<meta http-equiv="refresh" content="300"><title>SMC Scanner</title>'
            '<style>body{font-family:sans-serif;margin:12px}table{border-collapse:collapse;width:100%;font-size:13px}'
            'td,th{border:1px solid #8884;padding:5px;white-space:nowrap}div{overflow-x:auto}'
            '.acc{display:flex;flex-wrap:wrap;gap:8px}.acc p{flex:1 1 140px;border:1px solid #8884;border-radius:8px;'
            'padding:8px;margin:0}</style>'
            f'<h2>SMC + Price Action Scanner</h2><p>آخر تحديث: {NOW:%Y-%m-%d %H:%M} UTC | Credits اليوم: '
            f'{credits_used(db)}/{DAILY_CREDIT_LIMIT}</p>'
            '<h3>الحساب التجريبي</h3><div class="acc">'
            f'<p>الرصيد<br><b>{round(bal, 2)}$</b></p><p>Equity (مع المفتوح)<br><b>{round(equity, 2)}$</b></p>'
            f'<p>الصافي منذ البداية<br>{_col(net, "$")} ({_col(net_pct, "%")})</p>'
            f'<p>مفتوحة: <b>{n_open}</b><br>معلّقة: <b>{n_pend}</b> | مقفولة: <b>{n_closed}</b></p></div>'
            '<h3>الصفقات المفتوحة (تتحدث كل فحص)</h3>' +
            _tbl(["الزوج", "الاستراتيجية", "الاتجاه", "الحالة", "دخول", "SL", "TP1", "TP2", "TP3", "R", "$", "%"], open_rows) +
            '<h3>الصفقات المقفولة</h3>' +
            _tbl(["الإغلاق", "الزوج", "الاستراتيجية", "الاتجاه", "النتيجة", "R", "$", "%"], closed_rows) +
            '<h3>أداء كل استراتيجية</h3>' +
            _tbl(["الاستراتيجية", "إشارات", "مقفولة", "نسبة النجاح", "مجموع R", "ربح/خسارة"], stats) +
            '<h3>حالة الأزواج</h3>' + _tbl(["الزوج", "آخر فحص", "الحالة", "ملاحظة"], scn) +
            '<h3>آخر الإشارات</h3>' +
            _tbl(["الوقت", "الزوج", "الاتجاه", "فريم", "دخول", "SL", "TP1", "TP2", "TP3", "ملاحظة", "الاستراتيجية"],
                 [list(r) for r in sig]) + '</html>')
    open(PAGE, "w", encoding="utf-8").write(html)

# ---------------- main ----------------
def main():
    db = init()
    apply_deposits(db)
    retire_symbols(db)
    if market_closed():
        log(db, "ALL", "closed", "weekend - no credits used"); render(db); return
    events = get_events()
    for sym in SYMBOLS:
        try:
            blk = news_block(sym, events)
            if blk:
                log(db, sym, "paused-news", blk); continue          # no fetch = credits saved
            if credits_used(db) >= DAILY_CREDIT_LIMIT:
                log(db, sym, "credit-limit", "daily cap reached"); continue
            fetch_new(db, sym); update_trades(db, sym); time.sleep(8)                       # 8 calls/min free limit
            d = load(db, sym)
            if len(d["4h"]) < 30:
                log(db, sym, "warming-up", "not enough history"); continue
            sigs, status = analyze(d)
            if not sigs:
                log(db, sym, "no-trade", status); continue
            dg = 3 if "JPY" in sym else 2 if "XAU" in sym else 5
            sent = 0
            for sig in sigs:
                if db.execute("SELECT 1 FROM signals WHERE symbol=? AND direction=? AND strategy=? AND ts>?", (
                        sym, sig["dir"], sig["strategy"],
                        (NOW - timedelta(hours=DEDUP_HOURS)).strftime("%Y-%m-%d %H:%M"))).fetchone():
                    continue
                e, s_, (t1, t2, t3) = round(sig["entry"], dg), round(sig["sl"], dg), [round(t, dg) for t in sig["tps"]]
                db.execute("INSERT INTO signals VALUES(?,?,?,?,?,?,?,?,?,?,?)", (
                    NOW.strftime("%Y-%m-%d %H:%M"), sym, sig["dir"], sig["tf"], e, s_, t1, t2, t3,
                    sig["note"], sig["strategy"]))
                open_paper(db, sym, sig, dg)
                name = "SMC" if sig["strategy"] == "SMC" else "Pure Price Action"
                telegram(f"🔔 [{name}] {sym} — {sig['dir']} LIMIT ({sig['tf']})\nدخول: {e}\nوقف الخسارة: {s_}\n"
                         f"TP1 (1:3): {t1}\nTP2 (1:4.5): {t2}\nTP3 (1:6): {t3}\n{sig['note']}")
                sent += 1
            log(db, sym, "SIGNAL" if sent else "duplicate", f"{sent} sent")
        except Exception as ex:
            log(db, sym, "error", str(ex)[:200])
    render(db)

if __name__ == "__main__":
    main()
