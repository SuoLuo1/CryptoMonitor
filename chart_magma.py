#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import json, os
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
import mplfinance as mpf

font = '/root/CryptoMonitor/SimHei.ttf'
if os.path.exists(font):
    font_manager.fontManager.addfont(font)
    matplotlib.rcParams['font.sans-serif'] = ['SimHei']
    matplotlib.rcParams['axes.unicode_minus'] = False

c4 = json.load(open('/root/CryptoMonitor/screen_4h_cache.json'))
rows = c4['MAGMAUSDT']
df = pd.DataFrame([r[:6] for r in rows], columns=['t','o','h','l','c','v'])
df['dt'] = pd.to_datetime(df['t'], unit='ms')
for col in ['o','h','l','c','v']:
    df[col] = df[col].astype(float)
df = df.set_index('dt')[['o','h','l','c','v']]
df.columns = ['Open','High','Low','Close','Volume']
df = df[(df.index >= '2026-10-01') & (df.index <= '2026-11-10 23:59')]

marks = [
    ('2026-10-19 12:57:05', 'Start1 10-19', 'green'),
    ('2026-10-28 12:18:40', 'Start2 10-28', 'green'),
    ('2026-10-30 13:21:14', 'Launch 10-30', '#2196f3'),
    ('2026-11-02 12:28:42', 'No1 11-02', 'red'),
    ('2026-11-05 14:50:41', 'No2 11-05', 'red'),
    ('2026-11-06 12:11:27', 'No3 11-06', 'red'),
]
vts = [pd.Timestamp(t).tz_localize('Asia/Shanghai').tz_convert('UTC').tz_localize(None) for t,_,_ in marks]
cols = [c for _,_,c in marks]

mc = mpf.make_marketcolors(up='#26a69a', down='#ef5350', edge='inherit', wick='inherit', volume='in')
style = mpf.make_mpf_style(base_mpf_style='nightclouds', marketcolors=mc,
                           rc={'font.sans-serif': ['SimHei'], 'axes.unicode_minus': False})
os.makedirs('/root/CryptoMonitor/charts_magma', exist_ok=True)
out = '/root/CryptoMonitor/charts_magma/MAGMA_4h.png'
mpf.plot(df, type='candle', volume=True, mav=(20,50), style=style,
         title='MAGMAUSDT 4H  green=Start(10-19,10-28)  blue=Launch(10-30)  red=No(11-02,11-05,11-06)',
         vlines=dict(vlines=vts, colors=cols, linewidths=1.2, linestyle='--'),
         figsize=(14,8), tight_layout=True,
         savefig=dict(fname=out, dpi=110))
print(out)
