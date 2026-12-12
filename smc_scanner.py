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
SYMBOLS = ["XAU/USD", "EUR/USD", "GBP/USD", "USD/JPY", "GBP/JPY"]  # 5 symbols = ~480 credits/day (limit 800)
DAILY_CREDIT_LIMIT = 780
REQUIRE = "both"            # "both" = SMC + PriceAction must agree | "either"
TP_R = (3.0, 4.5, 6.0)      # 3 targets, first one = 1:3 minimum
MAX_RISK_ATR1H = 1.5        # skip trades whose stop is too wide
NEWS_BEFORE, NEWS_AFTER = 60, 30   # minutes
DEDUP_HOURS = 4
DB, PAGE = "trading.db", "docs/index.html"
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
    """)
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
            for v in j["values"] if datetime.fromisoformat(v["datetime"]) <= limit]  # closed candles only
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

def market_closed():
    wd, h = NOW.weekday(), NOW.hour
    return wd == 5 or (wd == 4 and h >= 22) or (wd == 6 and h < 22)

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
            if risk <= 0 or risk > MAX_RISK_ATR1H * a1: continue
            tps = [entry + risk * m for m in TP_R]
            found[name] = dict(strategy=name, dir="BUY" if sign == 1 else "SELL", tf=tf,
                               entry=entry * sign, sl=stop * sign, tps=[t * sign for t in tps])
    out = list(found.values())
    if len(out) == 2:
        for o in out: o["note"] = "SMC+PA CONFLUENCE"
    else:
        for o in out: o["note"] = "single strategy"
    return out, ("signal" if out else f"bias {'UP' if sign == 1 else 'DOWN'}, no setup")

# ---------------- alerts + dashboard ----------------
def telegram(text):
    if TG_TOKEN and TG_CHAT:
        requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                      json={"chat_id": TG_CHAT, "text": text}, timeout=20)

def render(db):
    sig = db.execute("SELECT * FROM signals ORDER BY ts DESC LIMIT 50").fetchall()
    scn = db.execute("SELECT symbol, MAX(ts), status, note FROM scans GROUP BY symbol").fetchall()
    st = db.execute("SELECT COALESCE(strategy,'-'), COUNT(*) FROM signals GROUP BY strategy").fetchall()
    stats = "<h3>عدد الصفقات لكل استراتيجية</h3><table><tr><th>الاستراتيجية</th><th>العدد</th></tr>" + \
            "".join(f"<tr><td>{a}</td><td>{b}</td></tr>" for a, b in st) + "</table>"
    td = lambda r: "".join(f"<td>{x}</td>" for x in r)
    html = f"""<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="300">
<title>SMC Scanner</title><style>body{{font-family:sans-serif;margin:12px}}table{{border-collapse:collapse;width:100%;font-size:13px}}
td,th{{border:1px solid #8884;padding:5px}}div{{overflow-x:auto}}</style>
<h2>SMC + Price Action Scanner</h2><p>آخر تحديث: {NOW:%Y-%m-%d %H:%M} UTC | Credits اليوم: {credits_used(db)}/{DAILY_CREDIT_LIMIT}</p>
<h3>حالة الأزواج</h3><div><table><tr><th>الزوج</th><th>آخر فحص</th><th>الحالة</th><th>ملاحظة</th></tr>
{''.join('<tr>'+td(r)+'</tr>' for r in scn)}</table></div>
<h3>آخر الصفقات</h3><div><table><tr><th>الوقت</th><th>الزوج</th><th>الاتجاه</th><th>فريم</th><th>دخول</th><th>SL</th><th>TP1</th><th>TP2</th><th>TP3</th><th>ملاحظة</th><th>الاستراتيجية</th></tr>
{''.join('<tr>'+td(r)+'</tr>' for r in sig)}</table></div>{stats}</html>"""
    open(PAGE, "w", encoding="utf-8").write(html)

# ---------------- main ----------------
def main():
    db = init()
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
            fetch_new(db, sym); time.sleep(8)                       # 8 calls/min free limit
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
