#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""9/18-12/30 全量：1h K 线前向涨幅 + 12h 段首/3m 启动统计。"""
import sqlite3, re, time, json, urllib.request, os
import pandas as pd, numpy as np

ALERTS = '/root/CryptoMonitor/alerts.db'
CACHE = '/root/CryptoMonitor/pump_1h.sqlite3'
OUT = '/root/CryptoMonitor/pump_stats_alerts_dec.csv'

# ---------- alerts ----------
conn = sqlite3.connect(ALERTS)
df = pd.read_sql("""
    SELECT id, symbol, timestamp, signal_type, price_at_alert, message
    FROM alerts
    WHERE priority='urgent' AND price_at_alert IS NOT NULL
      AND timestamp BETWEEN '2026-09-18' AND '2026-12-30 23:59'
    ORDER BY symbol, timestamp
""", conn)
df['ts'] = pd.to_datetime(df['timestamp'])
BULL = {'🚀暴涨', '🚀暴涨3m', '📈爬升'}
BEAR = {'🩸暴跌', '🩸暴跌3m', '📉阴跌'}
STRONG = {'🚀暴涨', '🚀暴涨3m'}
df['is_bull'] = df['signal_type'].isin(BULL)
df['is_bear'] = df['signal_type'].isin(BEAR)
df['is_strong'] = df['signal_type'].isin(STRONG)
def volx(m):
    mm = re.search(r'放量:\s*([\d.]+)x', str(m))
    return float(mm.group(1)) if mm else np.nan
df['volx'] = df['message'].map(volx)

seg_first, bull_first, m3_first, seg_start_type, seg_start_time, prev_type = [], [], [], [], [], []
for sym, g in df.groupby('symbol', sort=False):
    prev_any = None; prev_bull = None; prev_strong = None
    seg_type = None; seg_time = None; prev_type_row = None
    for row in g.itertuples():
        t = row.ts
        gap_any = (t - prev_any).total_seconds() / 3600 if prev_any is not None else 999
        sf = gap_any > 12
        if sf:
            seg_type = row.signal_type; seg_time = t
        seg_first.append(sf)
        seg_start_type.append(seg_type); seg_start_time.append(seg_time)
        prev_type.append(prev_type_row)
        if row.is_bull:
            gap_bull = (t - prev_bull).total_seconds() / 3600 if prev_bull is not None else 999
            bull_first.append(gap_bull > 12)
            prev_bull = t
        else:
            bull_first.append(False)
        if row.is_strong:
            gap_s = (t - prev_strong).total_seconds() / 3600 if prev_strong is not None else 999
            m3_first.append(gap_s > 12)
            prev_strong = t
        else:
            m3_first.append(False)
        prev_any = t; prev_type_row = row.signal_type
df['seg_first'] = seg_first
df['bull_first'] = bull_first
df['m3_first'] = m3_first
df['seg_start_type'] = seg_start_type
df['seg_start_time'] = pd.to_datetime(seg_start_time)
df['prev_type'] = prev_type
df['prev_gap_h'] = (df['ts'] - df.groupby('symbol')['ts'].shift(1)).dt.total_seconds() / 3600
# gap since last strong (for 2h rule)
gap_s = []
for sym, g in df.groupby('symbol', sort=False):
    last = None
    for row in g.itertuples():
        if row.is_strong:
            gap_s.append((row.ts - last).total_seconds() / 3600 if last is not None else 999)
            last = row.ts
        else:
            gap_s.append(np.nan)
df['gap_strong_h'] = gap_s
df['alert_ms'] = (df['ts'].dt.tz_localize('Asia/Shanghai').dt.tz_convert('UTC').astype('int64') // 10**6)

# ---------- 1h cache ----------
c = sqlite3.connect(CACHE)
c.execute("""CREATE TABLE IF NOT EXISTS klines(
    symbol TEXT NOT NULL, open_time_ms INTEGER NOT NULL,
    high REAL, low REAL, close REAL, PRIMARY KEY(symbol, open_time_ms))""")
c.commit()
START_MS = int(pd.Timestamp('2026-09-17 00:00:00').tz_localize('Asia/Shanghai').tz_convert('UTC').timestamp() * 1000)
END_MS = int(pd.Timestamp('2026-12-31 00:00:00').tz_localize('Asia/Shanghai').tz_convert('UTC').timestamp() * 1000)

def fetch(sym, start_ms, limit=1500):
    u = f'https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1h&startTime={start_ms}&limit={limit}'
    for _ in range(3):
        try:
            with urllib.request.urlopen(u, timeout=20) as r:
                d = json.load(r)
            if d is None: return []
            return d
        except Exception:
            time.sleep(1.0)
    return []

syms = sorted(df['symbol'].unique())
missing = []
for i, sym in enumerate(syms, 1):
    if not sym.endswith('USDT'):
        continue
    r = c.execute("SELECT COUNT(*), MIN(open_time_ms), MAX(open_time_ms) FROM klines WHERE symbol=?", (sym,)).fetchone()
    if r and r[0] > 0 and r[1] <= START_MS + 3*86400*1000 and r[2] >= END_MS - 2*86400*1000:
        continue
    bars = []
    st = START_MS
    while st < END_MS:
        d = fetch(sym, st)
        if not d: break
        bars.extend(d)
        last = d[-1][0]
        if last < st: break
        st = last + 3600*1000
        if len(d) < 1500: break
        time.sleep(0.03)
    rows = [(sym, int(b[0]), float(b[2]), float(b[3]), float(b[4])) for b in bars]
    if rows:
        c.executemany("INSERT OR REPLACE INTO klines VALUES (?,?,?,?,?)", rows)
        c.commit()
    else:
        missing.append(sym)
    if i % 50 == 0:
        print(f'fetched {i}/{len(syms)} cache_rows={c.execute("SELECT COUNT(*) FROM klines").fetchone()[0]}', flush=True)
    time.sleep(0.02)
print('fetch done, missing', len(missing), flush=True)

# ---------- forward areturns ----------
f24, f7, d24 = [], [], []
for sym, g in df.groupby('symbol', sort=False):
    bars = pd.read_sql("SELECT open_time_ms, high, low FROM klines WHERE symbol=? ORDER BY open_time_ms", c, params=(sym,))
    if bars.empty:
        f24.extend([np.nan]*len(g)); f7.extend([np.nan]*len(g)); d24.extend([np.nan]*len(g)); continue
    times = bars['open_time_ms'].to_numpy()
    hi = bars['high'].astype(float); lo = bars['low'].astype(float)
    rmax24 = hi.rolling(24, min_periods=1).max().shift(-24).to_numpy()
    rmax7 = hi.rolling(168, min_periods=1).max().shift(-168).to_numpy()
    rmin24 = lo.rolling(24, min_periods=1).min().shift(-24).to_numpy()
    ams = g['alert_ms'].to_numpy()
    valid = (ams >= times[0]) & (ams <= times[-1])
    idx = np.searchsorted(times, ams, side='left')
    idx = np.clip(idx, 0, len(times)-1)
    px = g['price_at_alert'].to_numpy()
    f24.extend(np.where(valid, rmax24[idx]/px - 1, np.nan).tolist())
    f7.extend(np.where(valid, rmax7[idx]/px - 1, np.nan).tolist())
    d24.extend(np.where(valid, rmin24[idx]/px - 1, np.nan).tolist())
df['fwd24'] = f24; df['fwd7'] = f7; df['dd24'] = d24
df['big24'] = df['fwd24'] >= 0.5
df['big7'] = df['fwd7'] >= 1.0
df.to_csv(OUT, index=False)
print('saved', OUT, df.shape, flush=True)
print(df.groupby('signal_type').agg(n=('id','size'), big24=('big24','sum'), big7=('big7','sum')).sort_values('n', ascending=False).to_string(), flush=True)
print('\n=== seg_first ===', int(df.seg_first.sum()), 'big24', int(df[df.seg_first].big24.sum()), 'big7', int(df[df.seg_first].big7.sum()), flush=True)
b = df[df.is_bull]
for g in ['big24','big7']:
    first = b[b[g]].sort_values('ts').groupby('symbol').head(1)
    print(f'first {g} per symbol n={len(first)} pushed={int(first.seg_first.sum())} buried={int((~first.seg_first).sum())}', flush=True)
m = df[df.m3_first]
for g in ['big24','big7']:
    s = m[m[g]]
    print(f'm3_first {g} n={len(s)} pushed={int(s.seg_first.sum())} buried={int((~s.seg_first).sum())}', flush=True)
