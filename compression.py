#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""山寨波动率压缩特征 + 与 BTC regime 的组合过滤测试。"""
import sqlite3
import pandas as pd
import numpy as np

CACHE = '/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3'


def main():
    iv = pd.read_csv('/root/CryptoMonitor/backtest_interval_long_10x/intervals.csv')
    iv['entry_utc'] = (pd.to_datetime(iv['entry_time']) - pd.Timedelta(hours=8)).dt.tz_localize('UTC')
    iv['month'] = iv['entry_time'].str[:7]
    iv['net'] = pd.to_numeric(iv['net'], errors='coerce')
    iv['day_ms'] = (iv['entry_utc'].astype('int64') // 86_400_000) * 86_400_000

    conn = sqlite3.connect(CACHE)
    bars = pd.read_sql('SELECT symbol,open_time_ms,open,high,low,close,volume FROM klines_1d', conn)
    conn.close()
    print('1d bars', len(bars), 'symbols', bars['symbol'].nunique())

    feats = {}
    for sym, g in bars.groupby('symbol'):
        g = g.sort_values('open_time_ms').reset_index(drop=True)
        c = g['close'].astype(float)
        h = g['high'].astype(float)
        l = g['low'].astype(float)
        prev = c.shift(1)
        tr = pd.concat([h - l, (h - prev).abs(), (l - prev).abs()], axis=1).max(axis=1)
        atr14 = tr.rolling(14).mean() / c * 100
        ma20 = c.rolling(20).mean()
        bbw = 4 * c.rolling(20).std() / ma20 * 100
        rng30 = (h.rolling(30).max() - l.rolling(30).min()) / c * 100
        atr_pct = atr14.rolling(90).apply(lambda s: (s.iloc[-1] >= s).mean() * 100, raw=False)
        bbw_pct = bbw.rolling(90).apply(lambda s: (s.iloc[-1] >= s).mean() * 100, raw=False)
        rng_pct = rng30.rolling(90).apply(lambda s: (s.iloc[-1] >= s).mean() * 100, raw=False)
        feats[sym] = (g['open_time_ms'].values, atr14.values, bbw.values, rng30.values,
                      atr_pct.values, bbw_pct.values, rng_pct.values)

    rows = []
    for _, r in iv.iterrows():
        f = feats.get(r['symbol'])
        rec = {'symbol': r['symbol'], 'entry_time': r['entry_time'], 'month': r['month'], 'net': r['net'],
               'liq': r['exit_reason'].startswith('爆仓')}
        if f is not None:
            times, atr, bbw, rng, atr_p, bbw_p, rng_p = f
            idx = np.searchsorted(times, r['day_ms'], side='left') - 1
            if idx >= 30 and not np.isnan(atr_p[idx]):
                rec.update({'atr14': atr[idx], 'bbw': bbw[idx], 'range30': rng[idx],
                            'atr_pct': atr_p[idx], 'bbw_pct': bbw_p[idx], 'range_pct': rng_p[idx]})
        rows.append(rec)
    comp = pd.DataFrame(rows)
    comp.to_csv('/root/CryptoMonitor/compression.csv', index=False)
    print('写出', len(comp), '行, 有压缩特征', comp['atr_pct'].notna().sum())

    reg = pd.read_csv('/root/CryptoMonitor/regime_btc.csv')
    df = comp.merge(reg.drop(columns=['month', 'net', 'liq'], errors='ignore'),
                    on=['symbol', 'entry_time'], how='left')
    df.to_csv('/root/CryptoMonitor/regime_compression.csv', index=False)
    print('合并', len(df), '行')

    def ev(name, mask):
        rs = df[mask.fillna(False)]
        if len(rs) < 50:
            print(f"  {name:<40} 样本不足 ({len(rs)})")
            return
        mon = rs.groupby('month')['net'].sum()
        print(f"  {name:<40} n={len(rs):>4} 净利={rs['net'].sum():>8.1f}U 均值={rs['net'].mean():>6.2f} "
              f"爆仓={rs['liq'].mean()*100:>5.1f}%  " + " ".join(f"{m[-2:]}月{mon.get(m,0):>+7.0f}" for m in ['2026-09','2026-10','2026-11']))

    print("\n=== 山寨波动率压缩过滤（long-only 4,886，10x） ===")
    ev('baseline', df['net'] == df['net'])
    for q in (20, 30, 40, 50):
        ev(f'ATR14 分位 < {q}', df['atr_pct'] < q)
        ev(f'BB带宽 分位 < {q}', df['bbw_pct'] < q)
        ev(f'30日区间 分位 < {q}', df['range_pct'] < q)
    ev('ATR<30 且 BBW<30', (df['atr_pct'] < 30) & (df['bbw_pct'] < 30))
    ev('ATR<30 且 BBW<30 且 BTC 1d above_all',
       (df['atr_pct'] < 30) & (df['bbw_pct'] < 30) & df['1d_above_all'])
    ev('ATR<30 且 BBW<30 且 BTC 1d above50 & 4h above50',
       (df['atr_pct'] < 30) & (df['bbw_pct'] < 30) & df['1d_above50'] & df['4h_above50'])
    ev('ATR<50 且 BTC 1d above_all', (df['atr_pct'] < 50) & df['1d_above_all'])
    ev('BTC 1d above_all & 4h above50',
       df['1d_above_all'] & df['4h_above50'])
    ev('BTC 1d above_all & 4h above50 & ATR<50',
       df['1d_above_all'] & df['4h_above50'] & (df['atr_pct'] < 50))
    ev('BTC 1d above_all & 4h above50 & BBW<50',
       df['1d_above_all'] & df['4h_above50'] & (df['bbw_pct'] < 50))


if __name__ == '__main__':
    main()
