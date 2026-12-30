#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""统计 9/18-11/27 报警信号的前向涨幅，以及 12h 段首逻辑漏掉多少暴涨起点。"""
import sqlite3, re
import pandas as pd, numpy as np

ALERTS = '/root/CryptoMonitor/alerts.db'
K5 = '/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3'
OUT = '/root/CryptoMonitor/pump_stats_alerts.csv'

conn = sqlite3.connect(ALERTS)
df = pd.read_sql("""
    SELECT id, symbol, timestamp, signal_type, price_at_alert, message
    FROM alerts
    WHERE priority='urgent' AND price_at_alert IS NOT NULL
      AND timestamp BETWEEN '2026-09-18' AND '2026-11-27 23:59'
    ORDER BY symbol, timestamp
""", conn)
df['ts'] = pd.to_datetime(df['timestamp'])
BULL = {'🚀暴涨', '🚀暴涨3m', '📈爬升'}
BEAR = {'🩸暴跌', '🩸暴跌3m', '📉阴跌'}
df['is_bull'] = df['signal_type'].isin(BULL)
df['is_bear'] = df['signal_type'].isin(BEAR)
def volx(m):
    mm = re.search(r'放量:\s*([\d.]+)x', str(m))
    return float(mm.group(1)) if mm else np.nan
df['volx'] = df['message'].map(volx)

# 段首 / 多头波首条 / 段起点类型 / 最近一次空头
seg_first, bull_first, seg_start_type, seg_start_time, last_bear_time, last_bear_type = [], [], [], [], [], []
for sym, g in df.groupby('symbol', sort=False):
    prev_any = None; prev_bull = None
    seg_type = None; seg_time = None
    bear_time = None; bear_type = None
    for row in g.itertuples():
        t = row.ts
        gap_any = (t - prev_any).total_seconds() / 3600 if prev_any is not None else 999
        sf = gap_any > 12
        if sf:
            seg_type = row.signal_type; seg_time = t
        seg_first.append(sf)
        seg_start_type.append(seg_type); seg_start_time.append(seg_time)
        if row.is_bull:
            gap_bull = (t - prev_bull).total_seconds() / 3600 if prev_bull is not None else 999
            bull_first.append(gap_bull > 12)
            prev_bull = t
        else:
            bull_first.append(False)
        if row.is_bear:
            bear_time = t; bear_type = row.signal_type
        last_bear_time.append(bear_time); last_bear_type.append(bear_type)
        prev_any = t
df['seg_first'] = seg_first
df['bull_first'] = bull_first
df['seg_start_type'] = seg_start_type
df['seg_start_time'] = pd.to_datetime(seg_start_time)
df['last_bear_time'] = pd.to_datetime(last_bear_time)
df['last_bear_type'] = last_bear_type
df['hours_since_bear'] = (df['ts'] - df['last_bear_time']).dt.total_seconds() / 3600
df['seg_start_price'] = np.nan
seg_price_map = df.set_index(['symbol', 'ts'])['price_at_alert'].to_dict()
df['seg_start_price'] = [seg_price_map.get((s, t), np.nan) if t is not None and not pd.isna(t) else np.nan
                         for s, t in zip(df['symbol'], df['seg_start_time'])]
df['alert_ms'] = (df['ts'].dt.tz_localize('Asia/Shanghai').dt.tz_convert('UTC').astype('int64') // 10**6)

k5 = sqlite3.connect(K5)
f24, f7, d24 = [], [], []
for sym, g in df.groupby('symbol', sort=False):
    bars = pd.read_sql("SELECT open_time_ms, high, low FROM klines WHERE symbol=? AND interval='5m' ORDER BY open_time_ms",
                       k5, params=(sym,))
    if bars.empty:
        f24.extend([np.nan]*len(g)); f7.extend([np.nan]*len(g)); d24.extend([np.nan]*len(g)); continue
    times = bars['open_time_ms'].to_numpy()
    hi = bars['high'].astype(float); lo = bars['low'].astype(float)
    rmax24 = hi.rolling(288, min_periods=1).max().shift(-288).to_numpy()
    rmax7 = hi.rolling(2016, min_periods=1).max().shift(-2016).to_numpy()
    rmin24 = lo.rolling(288, min_periods=1).min().shift(-288).to_numpy()
    ams = g['alert_ms'].to_numpy()
    valid = (ams >= times[0]) & (ams <= times[-1])
    idx = np.searchsorted(times, ams, side='left')
    idx = np.clip(idx, 0, len(times)-1)
    px = g['price_at_alert'].to_numpy()
    v24 = np.where(valid, rmax24[idx]/px - 1, np.nan)
    v7 = np.where(valid, rmax7[idx]/px - 1, np.nan)
    vd = np.where(valid, rmin24[idx]/px - 1, np.nan)
    f24.extend(v24.tolist())
    f7.extend(v7.tolist())
    d24.extend(vd.tolist())
df['fwd24'] = f24; df['fwd7'] = f7; df['dd24'] = d24
df['big24'] = df['fwd24'] >= 0.5
df['big7'] = df['fwd7'] >= 1.0
df.to_csv(OUT, index=False)
print('saved', OUT, df.shape)
print(df.groupby('signal_type').agg(n=('id','size'), big24=('big24','sum'), big7=('big7','sum')).sort_values('n', ascending=False).to_string())
