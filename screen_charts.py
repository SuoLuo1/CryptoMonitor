#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""给最近一个月的起涨点候选生成 K 线图。"""
import os, json
import pandas as pd, numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
import mplfinance as mpf

CACHE = '/root/CryptoMonitor/screen_1d_cache.json'
CAND = '/root/CryptoMonitor/screen_final_candidates.csv'
OUT = '/root/CryptoMonitor/charts_screen'
os.makedirs(OUT, exist_ok=True)
font_path = '/root/CryptoMonitor/SimHei.ttf'
if os.path.exists(font_path):
    font_manager.fontManager.addfont(font_path)
    matplotlib.rcParams['font.sans-serif'] = ['SimHei']
    matplotlib.rcParams['axes.unicode_minus'] = False

C = pd.read_csv(CAND)
cache = json.load(open(CACHE))
mc = mpf.make_marketcolors(up='#26a69a', down='#ef5350', edge='inherit', wick='inherit', volume='in')
style = mpf.make_mpf_style(base_mpf_style='nightclouds', marketcolors=mc,
                           rc={'font.sans-serif': ['SimHei'], 'axes.unicode_minus': False})
rows = []
for i, r in C.reset_index(drop=True).iterrows():
    bars = cache.get(r['symbol']) or []
    if len(bars) < 60:
        print('skip', r['symbol']); continue
    b = pd.DataFrame(bars, columns=['t','o','h','l','c','v','ct','qv','n','tb','tq','ig'])
    b['date'] = pd.to_datetime(b['t'], unit='ms', utc=True).dt.tz_localize(None)
    for c in ['o','h','l','c','v']: b[c] = b[c].astype(float)
    sig = pd.Timestamp(r['time']) - pd.Timedelta(hours=8)
    day = sig.floor('D')
    pre = b[b['date'] < day]
    post = b[b['date'] >= day]
    if len(pre) < 45:
        print('skip pre', r['symbol']); continue
    sl = pd.concat([pre.tail(65), post.head(35)]).reset_index(drop=True)
    sl = sl.set_index('date')[['o','h','l','c','v']]
    sl.columns = ['Open','High','Low','Close','Volume']
    # 入场日：取最接近的日线
    idx = sl.index[sl.index.searchsorted(day)] if sl.index.searchsorted(day) < len(sl) else sl.index[-1]
    oi = '' if pd.isna(r.get('oi')) else str(r.get('oi'))
    title = (f"#{i+1:02d} {r['symbol']}  {r['time']}  {r['type']}\n"
             f"位置60={r['pos60']:.0f}%  距60高={r['dist60']:.0f}%  妖史={r['pump90']:.0f}%  "
             f"量干={r['vol_dry']:.1f}  放量={r['volx']:.0f}x  {oi}")
    fname = f"{i+1:02d}_{r['symbol']}_{str(r['time'])[:10]}.png"
    mpf.plot(sl, type='candle', volume=True, mav=(20,50), style=style,
             title=title, ylabel='', ylabel_lower='',
             vlines=dict(vlines=[idx], colors='#ffd54f', linestyle='--', linewidths=1.2),
             figsize=(11,7), tight_layout=True, savefig=dict(fname=os.path.join(OUT,fname), dpi=110))
    rows.append(dict(编号=i+1, id=r['id'], symbol=r['symbol'], time=r['time'], type=r['type'], price=r['px'],
                     pos60=r['pos60'], dist60=r['dist60'], pump90=r['pump90'], vol_dry=r['vol_dry'], volx=r['volx'],
                     oi=oi, file=fname))
    print('ok', fname)
idx = pd.DataFrame(rows)
idx.to_csv(os.path.join(OUT,'index.csv'), index=False)
# html
cards = []
for _, r in idx.iterrows():
    cards.append(f"""<div class="card"><img src="{r['file']}"><div class="cap">#{r['编号']:02d} {r['symbol']} {r['time']} {r['type']} 价{r['price']}<br>
    位置{r['pos60']:.0f}% 距高{r['dist60']:.0f}% 妖史{r['pump90']:.0f}% 量干{r['vol_dry']:.1f} 放量{r['volx']:.0f}x {r['oi']}</div></div>""")
html = """<html><head><meta charset="utf-8"><style>
body{background:#111;color:#eee;font-family:sans-serif;margin:20px}
.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:18px}
.card{background:#1b1b1b;border-radius:8px;padding:8px}
.card img{width:100%;border-radius:4px}
.cap{font-size:13px;color:#bbb;margin-top:6px;line-height:1.4}
h1{font-size:18px}</style></head><body><h1>最近一个月起涨点候选（标 起涨点 / 不做）</h1>
<div class="grid">""" + "\n".join(cards) + "</div></body></html>"
open(os.path.join(OUT,'index.html'),'w').write(html)
print('total', len(idx))
