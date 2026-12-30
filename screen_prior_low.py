#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""用“离前低距离 + 4H 结构”重筛最近一个月的段首信号。"""
import json, time, os, urllib.request
import pandas as pd, numpy as np

F = pd.read_csv('/root/CryptoMonitor/screen_starts_features2.csv')
CACHE = '/root/CryptoMonitor/screen_4h_cache.json'
OUT = '/root/CryptoMonitor/screen_prior_low_candidates.csv'

def fetch(sym, limit=600):
    url = f'https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=4h&limit={limit}'
    for _ in range(3):
        try:
            with urllib.request.urlopen(url, timeout=15) as r:
                return json.load(r)
        except Exception:
            time.sleep(0.7)
    return None

def main():
    cache = json.load(open(CACHE)) if os.path.exists(CACHE) else {}
    syms = sorted(F['symbol'].unique())
    for i, s in enumerate(syms):
        if s in cache: continue
        d = fetch(s)
        cache[s] = d if d else []
        if i % 50 == 0:
            print(f'fetch {i}/{len(syms)} {s}', flush=True)
            json.dump(cache, open(CACHE, 'w'))
        time.sleep(0.06)
    json.dump(cache, open(CACHE, 'w'))
    print('cache done', len(cache), flush=True)

    rows = []
    for _, r in F.iterrows():
        bars = cache.get(r['symbol']) or []
        if len(bars) < 40: continue
        b = pd.DataFrame(bars, columns=['t','o','h','l','c','v','ct','qv','n','tb','tq','ig'])
        b['date'] = pd.to_datetime(b['t'], unit='ms', utc=True).dt.tz_localize(None)
        for c in ['o','h','l','c','v']: b[c] = b[c].astype(float)
        sig = pd.Timestamp(r['time']).tz_localize('Asia/Shanghai').tz_convert('UTC').tz_localize(None)
        pos = b['date'].searchsorted(sig, side='right') - 1
        if pos < 130: continue
        e = b.iloc[pos]; pre6 = b.iloc[pos-6:pos]; pre120 = b.iloc[pos-120:pos]
        rng = e['h'] - e['l']
        body = abs(e['c'] - e['o']) / rng if rng > 0 else 0
        cp = (e['c'] - e['l']) / rng if rng > 0 else 0
        prior_low = pre120['l'].min()
        rows.append(dict(id=r['id'], symbol=r['symbol'], time=r['time'], type=r['type'], px=r['px'],
                         pos60=r['pos60'], dist60=r['dist60'], pump90=r['pump90'], vol_dry=r['vol_dry'],
                         volx=r['volx'], amp=r['amp'], oi=r['oi'], turnover=r['turnover'], px_ema=r['px_ema'],
                         dist_low=(r['px']/prior_low-1)*100, body=body, close_pos=cp,
                         pre6_range=(pre6['h'].max()-pre6['l'].min())/r['px']*100,
                         breakout=bool(e['c'] > pre6['h'].max())))
    A = pd.DataFrame(rows)
    A.to_csv('/root/CryptoMonitor/screen_prior_low_features.csv', index=False)
    print('features', len(A), flush=True)

    # 实盘可用：离前低<=8，3m放量>=10，幅度<=5；爬升/阴跌只看离前低+缩量
    live = (A['dist_low'] <= 8) & (
        ((A['type'] == '🚀暴涨3m') & (A['volx'] >= 10) & (A['amp'] <= 5)) |
        ((A['type'] == '🚀暴涨') & (A['amp'] <= 8)) |
        ((A['type'].isin(['📈爬升', '📉阴跌'])) & (A['vol_dry'] <= 1.3))
    ) & (A['pre6_range'] <= 25)
    # 复盘版：再加 4H 实体/收盘位置（信号那根走完后才知道）
    review = live & (A['body'] >= 0.4) & (A['close_pos'] >= 0.6)
    for name, m in [('实盘版', live), ('复盘版', review)]:
        C = A[m].sort_values('time').copy()
        C['t'] = pd.to_datetime(C['time'])
        kept = []
        for sym, g in C.groupby('symbol'):
            last = None
            for _, row in g.sort_values('t').iterrows():
                if last is None or (row['t'] - last) > pd.Timedelta(hours=72):
                    kept.append(row); last = row['t']
        D = pd.DataFrame(kept)
        print(f'\n{name}: {len(D)} 条', flush=True)
        print(D[['symbol','time','type','px','dist_low','body','close_pos','volx','amp','pre6_range']].round(1).to_string(index=False), flush=True)
        D.to_csv(OUT.replace('.csv', f'_{name}.csv'), index=False)

if __name__ == '__main__':
    main()
