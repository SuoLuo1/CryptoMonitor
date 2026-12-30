#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""给 5 个对比样本生成 4H + 1H K 线图。"""
import os, json, time, urllib.request
import pandas as pd, numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
import mplfinance as mpf

OUT = '/root/CryptoMonitor/charts_mtf'
os.makedirs(OUT, exist_ok=True)
font = '/root/CryptoMonitor/SimHei.ttf'
if os.path.exists(font):
    font_manager.fontManager.addfont(font)
    matplotlib.rcParams['font.sans-serif'] = ['SimHei']
    matplotlib.rcParams['axes.unicode_minus'] = False

samples = [
    ('PHAROSUSDT', '2026-11-17 17:14:28', 0.45, '起涨点'),
    ('ONUSDT',     '2026-12-06 08:02:25', 0.06, '起涨点'),
    ('SHELLUSDT',  '2026-12-06 15:55:05', 0.02, '起涨点'),
    ('ATUSDT',     '2026-12-09 18:46:49', 0.05, '不做'),
    ('DOSUSDT',    '2026-12-09 19:08:40', 0.06, '不做'),
]

def kl(sym, interval, start_ms, limit):
    url = f'https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval={interval}&startTime={start_ms}&limit={limit}'
    for _ in range(3):
        try:
            with urllib.request.urlopen(url, timeout=20) as r:
                return json.load(r)
        except Exception:
            time.sleep(0.8)
    return []

mc = mpf.make_marketcolors(up='#26a69a', down='#ef5350', edge='inherit', wick='inherit', volume='in')
style = mpf.make_mpf_style(base_mpf_style='nightclouds', marketcolors=mc,
                           rc={'font.sans-serif': ['SimHei'], 'axes.unicode_minus': False})

rows = []
for i, (sym, tstr, px, label) in enumerate(samples, 1):
    sig = pd.Timestamp(tstr).tz_localize('Asia/Shanghai').tz_convert('UTC')
    sig_ms = int(sig.timestamp() * 1000)
    for tf, before_d, after_d, limit, bars_h in [('4h', 60, 20, 600, 4), ('1h', 10, 5, 400, 1)]:
        start = sig_ms - before_d * 86400 * 1000
        data = kl(sym, tf, start, limit)
        if not data:
            print('no data', sym, tf); continue
        d = pd.DataFrame(data, columns=['t','o','h','l','c','v','ct','qv','n','tb','tq','ig'])
        d['date'] = pd.to_datetime(d['t'], unit='ms', utc=True).dt.tz_localize(None)
        for c in ['o','h','l','c','v']: d[c] = d[c].astype(float)
        sig_naive = sig.tz_localize(None)
        d = d[(d['date'] >= sig_naive - pd.Timedelta(days=before_d)) & (d['date'] <= sig_naive + pd.Timedelta(days=after_d))]
        if len(d) < 20:
            print('short', sym, tf, len(d)); continue
        d = d.set_index('date')[['o','h','l','c','v']]
        d.columns = ['Open','High','Low','Close','Volume']
        pos = d.index.searchsorted(sig_naive)
        idx = d.index[min(pos, len(d)-1)]
        fname = f"{i:02d}_{sym}_{tf}.png"
        title = f"{sym}  {tstr}  [{label}]  {tf.upper()}"
        mpf.plot(d, type='candle', volume=True, mav=(20,50), style=style,
                 title=title, ylabel='', ylabel_lower='',
                 vlines=dict(vlines=[idx], colors='#ffd54f', linestyle='--', linewidths=1.2),
                 figsize=(12,7), tight_layout=True,
                 savefig=dict(fname=os.path.join(OUT,fname), dpi=110))
        rows.append(dict(编号=i, symbol=sym, time=tstr, label=label, tf=tf, file=fname))
        print('ok', fname)

idx = pd.DataFrame(rows)
idx.to_csv(os.path.join(OUT,'index.csv'), index=False)
# HTML: 每个样本一行，4H 左、1H 右
cards = []
for i, (sym, tstr, px, label) in enumerate(samples, 1):
    imgs = idx[idx['编号']==i]
    def img(tf):
        r = imgs[imgs['tf']==tf]
        return f'<img src="{r.iloc[0]["file"]}">' if len(r) else '<div>无</div>'
    cards.append(f"""<div class="card"><h3>#{i:02d} {sym} {tstr} · {label}</h3>
    <div class="two"><div><div class="lab">4H</div>{img('4h')}</div><div><div class="lab">1H</div>{img('1h')}</div></div></div>""")
html = """<html><head><meta charset="utf-8"><style>
body{background:#111;color:#eee;font-family:sans-serif;margin:20px}
.card{background:#1b1b1b;border-radius:8px;padding:10px;margin-bottom:18px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:12px}
img{width:100%;border-radius:4px}.lab{color:#ffd54f;font-size:13px;margin:4px 0}
h3{font-size:15px;margin:4px 0 10px}</style></head><body>
<h1>5 个对比样本 · 4H / 1H</h1>""" + "\n".join(cards) + "</body></html>"
open(os.path.join(OUT,'index.html'),'w').write(html)
print('done', len(idx))
