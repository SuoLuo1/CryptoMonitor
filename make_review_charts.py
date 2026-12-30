#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成 100 个边界样本的 K 线图（日线 + 成交量 + EMA20/50），供人工标注起涨点/中继。"""
import os
import sqlite3
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
import mplfinance as mpf

CACHE = '/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3'
OUT = '/root/CryptoMonitor/charts_review'
os.makedirs(OUT, exist_ok=True)

# 中文字体
font_path = '/root/CryptoMonitor/SimHei.ttf'
if os.path.exists(font_path):
    font_manager.fontManager.addfont(font_path)
    matplotlib.rcParams['font.sans-serif'] = ['SimHei']
    matplotlib.rcParams['axes.unicode_minus'] = False


def main():
    df = pd.read_csv('/root/CryptoMonitor/entry_features_all.csv')
    labeled = pd.read_csv('/root/CryptoMonitor/loss_samples_30.csv')
    lab = set(labeled['symbol'] + '|' + labeled['entry_time'])
    df = df[~df['key'].isin(lab)].copy()
    df['entry_utc'] = (pd.to_datetime(df['entry_time']) - pd.Timedelta(hours=8)).dt.tz_localize('UTC')
    df['day'] = df['entry_utc'].dt.floor('D').dt.tz_localize(None)

    A = df[(df['pos60'] <= 40) & (df['dist60'] <= -40) & (df['max7pump90'] >= 50) &
           (df['vol_surge_1h'] >= 1.5) & (df['vol_surge_1h'] < 3)].copy()
    B = df[(df['vol_surge_1h'] >= 3) & ((df['pos60'] >= 60) | (df['dist60'] >= -15))].copy()

    def pick(sub, n=50):
        parts = []
        for m, k in [('2026-09', int(n * 0.4)), ('2026-10', int(n * 0.4)), ('2026-11', n - int(n * 0.4) * 2)]:
            g = sub[sub['month'] == m]
            if len(g):
                parts.append(g.sample(min(k, len(g)), random_state=100 + int(m[-2:])))
        s = pd.concat(parts) if parts else sub.head(0)
        if len(s) < n:
            rest = sub.drop(s.index)
            if len(rest):
                s = pd.concat([s, rest.sample(min(n - len(s), len(rest)), random_state=7)])
        return s.head(n)

    samples = pd.concat([pick(A).assign(cat='A 低位/历史OK 但量能边界'),
                         pick(B).assign(cat='B 高量但位置差')]).reset_index(drop=True)

    conn = sqlite3.connect(CACHE)
    bars = pd.read_sql('SELECT symbol,open_time_ms,open,high,low,close,volume FROM klines_1d', conn)
    conn.close()
    bars['date'] = pd.to_datetime(bars['open_time_ms'], unit='ms')
    bars = bars.sort_values(['symbol', 'date'])

    mc = mpf.make_marketcolors(up='#26a69a', down='#ef5350', edge='inherit', wick='inherit', volume='in')
    style = mpf.make_mpf_style(base_mpf_style='nightclouds', marketcolors=mc,
                               rc={'font.sans-serif': ['SimHei'], 'axes.unicode_minus': False})

    index_rows = []
    made = 0
    for i, r in samples.iterrows():
        g = bars[bars['symbol'] == r['symbol']].copy()
        if len(g) < 80:
            continue
        day = r['day']
        pre = g[g['date'] < day]
        post = g[g['date'] >= day]
        if len(pre) < 45:
            continue
        sl = pd.concat([pre.tail(65), post.head(35)]).reset_index(drop=True)
        if len(sl) < 60:
            continue
        sl = sl.set_index('date')[['open', 'high', 'low', 'close', 'volume']]
        sl.columns = ['Open', 'High', 'Low', 'Close', 'Volume']
        # 最近的一根日线作为入场标记
        idx = sl.index[sl.index.searchsorted(day)] if day <= sl.index[-1] else sl.index[-1]
        title = (f"#{i+1:03d} {r['symbol']}  {r['entry_time']}   {r['cat']}\n"
                 f"位置60={r['pos60']:.0f}%  距60高={r['dist60']:.0f}%  妖史={r['max7pump90']:.0f}%  "
                 f"量={r['vol_surge_1h']:.1f}x  20日区间={r['range20']:.0f}%")
        try:
            fig, axes = mpf.plot(sl, type='candle', volume=True, mav=(20, 50), style=style,
                                 title=title, ylabel='Price', ylabel_lower='Volume',
                                 vlines=dict(vlines=[idx], colors='#ffd54f', linestyle='--', linewidths=1.2),
                                 figsize=(11, 7), returnfig=True, warn_too_much_data=1000)
            fig.savefig(os.path.join(OUT, f"{i+1:03d}_{r['symbol']}_{r['entry_time'][:10]}.png"),
                        dpi=100, bbox_inches='tight')
            plt.close(fig)
            made += 1
            index_rows.append({
                '编号': i + 1, 'category': r['cat'], 'symbol': r['symbol'], 'entry_time': r['entry_time'],
                'pos60': round(r['pos60'], 1), 'dist60': round(r['dist60'], 1),
                'max7pump90': round(r['max7pump90'], 1), 'vol_surge_1h': round(r['vol_surge_1h'], 2),
                'range20': round(r['range20'], 1), 'net': round(r['net'], 2),
                'file': f"{i+1:03d}_{r['symbol']}_{r['entry_time'][:10]}.png",
            })
        except Exception as exc:
            print('skip', r['symbol'], r['entry_time'], exc)
        if (i + 1) % 10 == 0:
            print(f"chart {i+1}/{len(samples)} made={made}", flush=True)

    idx = pd.DataFrame(index_rows)
    idx.to_csv(os.path.join(OUT, 'index.csv'), index=False, encoding='utf-8-sig')
    # 简单 HTML 画廊
    html = ['<html><head><meta charset="utf-8"><title>Review charts</title>',
            '<style>body{background:#111;color:#ddd;font-family:sans-serif} '
            '.g{display:grid;grid-template-columns:1fr 1fr;gap:18px} .c{background:#1b1b1b;padding:8px} '
            'img{width:100%} .m{font-size:13px;color:#aaa}</style></head><body>',
            f'<h2>边界样本 {len(idx)} 张 - 按编号回复“起涨点/中继/不做”</h2><div class="g">']
    for _, r in idx.iterrows():
        html.append(f'<div class="c"><img src="{r["file"]}"><div class="m">#{r["编号"]:03d} {r["symbol"]} '
                    f'{r["entry_time"]} | {r["category"]} | 位置{r["pos60"]}% 距高{r["dist60"]}% '
                    f'妖史{r["max7pump90"]}% 量{r["vol_surge_1h"]}x</div></div>')
    html.append('</div></body></html>')
    open(os.path.join(OUT, 'index.html'), 'w', encoding='utf-8').write('\n'.join(html))
    print(f'完成 {made} 张 -> {OUT}')


if __name__ == '__main__':
    main()
