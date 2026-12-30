#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BTC regime 过滤测试：1h / 4h / 1d 的 EMA20/50/70、回踩、7d 波动率。"""
import urllib.request, urllib.parse, json, time
import pandas as pd
import numpy as np

BASE = 'https://fapi.binance.com'
STEP = {'1h': pd.Timedelta(hours=1), '4h': pd.Timedelta(hours=4), '1d': pd.Timedelta(days=1)}


def fetch(symbol, interval, start, end):
    out = []
    cur = int(pd.Timestamp(start, tz='UTC').timestamp() * 1000)
    end_ms = int(pd.Timestamp(end, tz='UTC').timestamp() * 1000)
    step_ms = int(STEP[interval].total_seconds() * 1000)
    while cur <= end_ms:
        q = urllib.parse.urlencode({'symbol': symbol, 'interval': interval, 'startTime': cur,
                                    'endTime': end_ms, 'limit': 1500})
        req = urllib.request.Request(f'{BASE}/fapi/v1/klines?{q}', headers={'User-Agent': 'regime/1.0'})
        data = json.loads(urllib.request.urlopen(req, timeout=20).read())
        if not data:
            break
        out += data
        nxt = int(data[-1][0]) + step_ms
        if nxt <= cur:
            break
        cur = nxt
        if len(data) < 1500:
            break
        time.sleep(0.12)
    df = pd.DataFrame(out, columns=['ot', 'o', 'h', 'l', 'c', 'v', 'ct', 'qv', 'n', 'tb', 'tq', 'ig'])
    df['open_time'] = pd.to_datetime(df['ot'].astype('int64'), unit='ms', utc=True)
    df['close'] = df['c'].astype(float)
    df['high'] = df['h'].astype(float)
    df['low'] = df['l'].astype(float)
    df['close_time'] = df['open_time'] + STEP[interval]
    return df[['open_time', 'close_time', 'close', 'high', 'low']].reset_index(drop=True)


def add_ema(df):
    for n in (20, 50, 70):
        df[f'ema{n}'] = df['close'].ewm(span=n, adjust=False).mean()
    df['align'] = (df['ema20'] > df['ema50']) & (df['ema50'] > df['ema70'])
    df['above_all'] = (df['close'] > df['ema20']) & (df['close'] > df['ema50']) & (df['close'] > df['ema70'])
    df['above50'] = df['close'] > df['ema50']
    df['above70'] = df['close'] > df['ema70']
    return df


def map_entry(df, entry_utc):
    # 最后一根已收盘的 bar
    idx = df['close_time'].searchsorted(entry_utc, side='right') - 1
    if idx < 80:
        return None
    row = df.iloc[idx]
    r = {
        'close': row['close'], 'ema20': row['ema20'], 'ema50': row['ema50'], 'ema70': row['ema70'],
        'above20': row['close'] > row['ema20'], 'above50': row['close'] > row['ema50'],
        'above70': row['close'] > row['ema70'], 'align': bool(row['align']),
        'above_all': bool(row['above_all']),
        'px_ema50': (row['close'] / row['ema50'] - 1) * 100,
        'slope50': (row['ema50'] / df.iloc[idx - 10]['ema50'] - 1) * 100,
    }
    # 最近 10 根内回踩过 EMA50 且当前仍在 EMA50 上方
    win = df.iloc[idx - 9: idx + 1]
    r['retest50'] = bool((win['low'] <= win['ema50'] * 1.01).any() and row['close'] > row['ema50'])
    # 最近 5 根内从下方上穿 EMA50
    win5 = df.iloc[idx - 4: idx + 1]
    cross = ((win5['close'].shift(1) <= win5['ema50'].shift(1)) & (win5['close'] > win5['ema50'])).any()
    r['reclaim50'] = bool(cross and row['close'] > row['ema50'])
    return r


def main():
    iv = pd.read_csv('/root/CryptoMonitor/backtest_interval_long_10x/intervals.csv')
    iv['entry_utc'] = (pd.to_datetime(iv['entry_time']) - pd.Timedelta(hours=8)).dt.tz_localize('UTC')
    iv['month'] = iv['entry_time'].str[:7]
    iv['net'] = pd.to_numeric(iv['net'], errors='coerce')

    start, end = '2026-07-01', '2026-11-14'
    tfs = {}
    for tf in ('1h', '4h', '1d'):
        df = fetch('BTCUSDT', tf, start, end)
        df = add_ema(df)
        tfs[tf] = df
        print(tf, 'bars', len(df), df['open_time'].min(), '->', df['open_time'].max())

    # BTC 7d 波动率（日收益标准差，滚动 7 天）
    d1 = tfs['1d'].copy()
    d1['ret1'] = d1['close'].pct_change() * 100
    d1['vol7'] = d1['ret1'].rolling(7).std()
    d1['vol7_pct'] = d1['vol7'].rolling(90).apply(lambda s: (s.iloc[-1] >= s).mean() * 100, raw=False)
    volmap = d1.set_index('close_time')[['vol7', 'vol7_pct']]

    rows = []
    for _, r in iv.iterrows():
        rec = {'symbol': r['symbol'], 'entry_time': r['entry_time'], 'month': r['month'], 'net': r['net'],
               'liq': r['exit_reason'].startswith('爆仓')}
        for tf in ('1d', '4h', '1h'):
            m = map_entry(tfs[tf], r['entry_utc'])
            if m:
                for k, v in m.items():
                    rec[f'{tf}_{k}'] = v
        # 7d vol：用入场 UTC 时刻之前最后一根日线
        idx = d1['close_time'].searchsorted(r['entry_utc'], side='right') - 1
        if idx >= 10:
            rec['btc_vol7'] = d1.iloc[idx]['vol7']
            rec['btc_vol7_pct'] = d1.iloc[idx]['vol7_pct']
        rows.append(rec)
    out = pd.DataFrame(rows)
    out.to_csv('/root/CryptoMonitor/regime_btc.csv', index=False)
    print('写出', len(out), '行')

    def ev(name, mask):
        rs = out[mask.fillna(False)]
        if len(rs) < 50:
            print(f"  {name:<34} 样本不足 ({len(rs)})")
            return
        mon = rs.groupby('month')['net'].sum()
        print(f"  {name:<34} n={len(rs):>4} 净利={rs['net'].sum():>8.1f}U 均值={rs['net'].mean():>6.2f} "
              f"爆仓={rs['liq'].mean()*100:>5.1f}%  " + " ".join(f"{m[-2:]}月{mon.get(m,0):>+7.0f}" for m in ['2026-09','2026-10','2026-11']))

    print("\n=== BTC regime 过滤（long-only 4,886 笔，B 口径，10x） ===")
    ev('baseline', out['net'] == out['net'])
    for tf in ('1d', '4h', '1h'):
        ev(f'{tf} close>EMA50', out[f'{tf}_above50'])
        ev(f'{tf} close>EMA20/50/70', out[f'{tf}_above_all'])
        ev(f'{tf} EMA20>50>70', out[f'{tf}_align'])
        ev(f'{tf} 回踩EMA50后仍在之上', out[f'{tf}_retest50'])
        ev(f'{tf} 5根内上穿EMA50', out[f'{tf}_reclaim50'])
    ev('7d波动率 < 1.5%', out['btc_vol7'] < 1.5)
    ev('7d波动率 < 2.0%', out['btc_vol7'] < 2.0)
    ev('7d波动率分位 < 50', out['btc_vol7_pct'] < 50)
    ev('1d above50 + 4h above50', out['1d_above50'] & out['4h_above50'])
    ev('1d above50 + 4h retest50', out['1d_above50'] & out['4h_retest50'])
    ev('1d above_all + 4h above50', out['1d_above_all'] & out['4h_above50'])
    ev('1d above50 + vol<2.0', out['1d_above50'] & (out['btc_vol7'] < 2.0))
    ev('4h above50 + vol<2.0', out['4h_above50'] & (out['btc_vol7'] < 2.0))


if __name__ == '__main__':
    main()
