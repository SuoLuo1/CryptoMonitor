#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""1h 成交量特征 + 按用户评价构造的过滤规则测试。"""
import sqlite3
import pandas as pd
import numpy as np
import urllib.request, urllib.parse, json, time, os

BASE = 'https://fapi.binance.com'


def fetch_1h(sym, start_ms, end_ms):
    out = []
    cur = start_ms
    while cur <= end_ms:
        q = urllib.parse.urlencode({'symbol': sym, 'interval': '1h', 'startTime': cur,
                                    'endTime': end_ms, 'limit': 1500})
        for attempt in range(5):
            try:
                data = json.loads(urllib.request.urlopen(
                    urllib.request.Request(f'{BASE}/fapi/v1/klines?{q}', headers={'User-Agent': 'vol/1.0'}),
                    timeout=20).read())
                break
            except Exception:
                time.sleep(min(2 ** attempt, 15))
        else:
            return out
        if not data:
            break
        out += data
        nxt = int(data[-1][0]) + 3_600_000
        if nxt <= cur:
            break
        cur = nxt
        if len(data) < 1500:
            break
        time.sleep(0.12)
    return out


def main():
    iv = pd.read_csv('/root/CryptoMonitor/backtest_interval_long_10x/intervals.csv')
    iv['entry_utc'] = (pd.to_datetime(iv['entry_time']) - pd.Timedelta(hours=8)).dt.tz_localize('UTC')
    iv['entry_ms'] = (iv['entry_utc'].astype('int64') // 10**6)
    cache = '/root/CryptoMonitor/backtest_interval/volume_1h.sqlite3'
    conn = sqlite3.connect(cache)
    conn.execute("""CREATE TABLE IF NOT EXISTS klines_1h (
        symbol TEXT, open_time_ms INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL,
        PRIMARY KEY(symbol, open_time_ms))""")
    conn.commit()

    syms = sorted(iv['symbol'].unique())
    # 先批量补数据
    for i, sym in enumerate(syms, 1):
        sub = iv[iv['symbol'] == sym]
        start = int(sub['entry_ms'].min()) - 2 * 86400 * 1000
        end = int(sub['entry_ms'].max()) + 2 * 3600 * 1000
        have = conn.execute("SELECT COUNT(*), MIN(open_time_ms), MAX(open_time_ms) FROM klines_1h WHERE symbol=?", (sym,)).fetchone()
        if have[0] > 50 and have[1] <= start + 86400 * 1000 and have[2] >= end - 86400 * 1000:
            continue
        rows = fetch_1h(sym, start, end)
        if rows:
            conn.executemany("INSERT OR REPLACE INTO klines_1h VALUES(?,?,?,?,?,?,?)",
                             [(sym, int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])) for r in rows])
            conn.commit()
        if i % 25 == 0:
            print(f'fetch {i}/{len(syms)} {sym}', flush=True)
        time.sleep(0.1)

    # 计算每个 entry 的成交量特征
    out = []
    for sym in syms:
        sub = iv[iv['symbol'] == sym]
        rows = conn.execute("SELECT open_time_ms,open,close,volume FROM klines_1h WHERE symbol=? ORDER BY open_time_ms", (sym,)).fetchall()
        if len(rows) < 24:
            continue
        times = np.array([r[0] for r in rows], dtype=np.int64)
        opens = np.array([r[1] for r in rows], dtype=float)
        closes = np.array([r[2] for r in rows], dtype=float)
        vols = np.array([r[3] for r in rows], dtype=float)
        for _, r in sub.iterrows():
            ms = int(r['entry_ms'])
            prev = (times >= ms - 24 * 3600 * 1000) & (times < ms)
            after = (times >= ms) & (times < ms + 2 * 3600 * 1000)
            if prev.sum() < 12 or after.sum() < 1:
                continue
            pv = vols[prev].mean()
            surge = vols[after].mean() / pv if pv > 0 else np.nan
            idx = np.searchsorted(times, ms, side='left')
            pre = slice(max(0, idx - 6), idx)
            green = int((closes[pre] > opens[pre]).sum())
            vt = vols[max(0, idx - 3):idx].sum() / vols[max(0, idx - 6):max(0, idx - 3)].sum() if idx >= 6 and vols[max(0, idx - 6):max(0, idx - 3)].sum() > 0 else np.nan
            out.append(dict(symbol=sym, entry_time=r['entry_time'], vol_surge_1h=surge,
                            green6_1h=green, vol_trend_1h=vt))
    vol = pd.DataFrame(out)
    vol.to_csv('/root/CryptoMonitor/volume_features.csv', index=False)
    print('volume features', len(vol))
    conn.close()


if __name__ == '__main__':
    main()
