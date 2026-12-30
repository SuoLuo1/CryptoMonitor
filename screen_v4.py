#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""v4: 10-01~12-11，多头波首条（忽略阴跌切段），A低位回踩 / B平台突破。"""
import json, re, sqlite3
import pandas as pd, numpy as np

ALERTS = '/root/CryptoMonitor/alerts.db'
C1 = '/root/CryptoMonitor/screen_1d_cache.json'
C4 = '/root/CryptoMonitor/screen_4h_cache.json'
OUT = '/root/CryptoMonitor/screen_v4_candidates.csv'

conn = sqlite3.connect(ALERTS)
df = pd.read_sql("SELECT id,symbol,timestamp,signal_type,price_at_alert,message FROM alerts "
                 "WHERE timestamp>='2026-10-01' AND timestamp<='2026-12-11 23:59' "
                 "AND priority='urgent' AND price_at_alert IS NOT NULL ORDER BY symbol,timestamp", conn)
df['t'] = pd.to_datetime(df['timestamp'])
BULL = {'🚀暴涨3m', '🚀暴涨', '📈爬升'}
df['bull'] = df['signal_type'].isin(BULL)

# 多头波首条
firsts = []
for sym, g in df.groupby('symbol'):
    last = None
    for _, r in g.iterrows():
        if r['bull']:
            gap = (r['t'] - last).total_seconds() / 3600 if last is not None else 999
            if gap > 12:
                firsts.append(r)
            last = r['t']
C = pd.DataFrame(firsts)
print('多头波首条', len(C), '其中3m', (C['signal_type'] == '🚀暴涨3m').sum(), flush=True)

c1 = json.load(open(C1)); c4 = json.load(open(C4))


def feat(sym, tstr, px):
    sig = pd.Timestamp(tstr).tz_localize('Asia/Shanghai').tz_convert('UTC').tz_localize(None)
    b1 = c1.get(sym); b4 = c4.get(sym)
    if not b1 or not b4 or len(b1) < 80 or len(b4) < 130:
        return None
    d1 = pd.DataFrame(b1, columns=['t','o','h','l','c','v','ct','qv','n','tb','tq','ig'])
    d1['date'] = pd.to_datetime(d1['t'], unit='ms', utc=True).dt.tz_localize(None)
    for c in ['o','h','l','c','v']: d1[c] = d1[c].astype(float)
    pre1 = d1[d1['date'] < sig.floor('D')].tail(90)
    if len(pre1) < 30: return None
    lo60 = pre1['l'].tail(60).min(); hi60 = pre1['h'].tail(60).max()
    pos60 = (px - lo60) / (hi60 - lo60) * 100 if hi60 > lo60 else np.nan
    dist60 = (px / hi60 - 1) * 100
    pump = (pre1['h'].rolling(7).max() / pre1['l'].rolling(7).min() - 1).max() * 100
    d4 = pd.DataFrame(b4, columns=['t','o','h','l','c','v','ct','qv','n','tb','tq','ig'])
    d4['date'] = pd.to_datetime(d4['t'], unit='ms', utc=True).dt.tz_localize(None)
    for c in ['o','h','l','c','v']: d4[c] = d4[c].astype(float)
    pos = d4['date'].searchsorted(sig, side='right') - 1
    if pos < 125: return None
    e = d4.iloc[pos]; pre6 = d4.iloc[pos-6:pos]; pre120 = d4.iloc[pos-120:pos]
    rng = e['h'] - e['l']
    body = abs(e['c'] - e['o']) / rng if rng > 0 else 0
    cp = (e['c'] - e['l']) / rng if rng > 0 else 0
    return dict(pos60=pos60, dist60=dist60, pump90=pump,
                dist_low=(px / pre120['l'].min() - 1) * 100,
                body=body, close_pos=cp,
                pre6_range=(pre6['h'].max() - pre6['l'].min()) / px * 100,
                breakout=bool(e['c'] > pre6['h'].max()))


rows = []
three = C[C['signal_type'] == '🚀暴涨3m']
for i, (_, r) in enumerate(three.iterrows()):
    if i % 500 == 0: print('  calc', i, '/', len(three), flush=True)
    f = feat(r['symbol'], r['timestamp'], float(r['price_at_alert']))
    if not f: continue
    m = str(r['message'])
    mx = re.search(r'放量: ([\d.]+)x', m); amp = re.search(r'幅度: ([\d.\-]+)%', m)
    f.update(id=r['id'], symbol=r['symbol'], time=r['timestamp'], px=float(r['price_at_alert']),
             volx=float(mx.group(1)) if mx else 0, amp=float(amp.group(1)) if amp else 99)
    rows.append(f)
F = pd.DataFrame(rows)
print('features', len(F), flush=True)

base = (F['pump90'] >= 40) & (F['volx'] >= 3) & (F['amp'] <= 5) & (F['close_pos'] >= 0.6)
A = base & (F['dist_low'] <= 8)
B = base & (F['pre6_range'] <= 12)
F['bucket'] = np.select([A, B], ['A低位回踩', 'B平台突破'], default='')
CAND = F[A | B].sort_values(['symbol', 'time']).copy()
CAND['t'] = pd.to_datetime(CAND['time'])
kept = []
for sym, g in CAND.groupby('symbol'):
    last = None
    for _, row in g.iterrows():
        if last is None or (row['t'] - last) > pd.Timedelta(hours=72):
            kept.append(row); last = row['t']
R = pd.DataFrame(kept).sort_values('time')
R.to_csv(OUT, index=False)
print('\n候选', len(R), flush=True)
print(R[['symbol','time','bucket','px','pos60','dist60','pump90','volx','amp','pre6_range','body','close_pos','dist_low']].round(1).to_string(index=False), flush=True)

for sym, t in [('ARCUSDT','2026-12-06 17:33:15'), ('BEAMXUSDT','2026-10-30 11:41:31'), ('LQTYUSDT','2026-11-29 16:03:58')]:
    hit = R[(R['symbol'] == sym) & (R['time'] == t)]
    print(sym, t, '在候选里' if len(hit) else '不在候选里', hit[['bucket']].to_dict('records') if len(hit) else '')
