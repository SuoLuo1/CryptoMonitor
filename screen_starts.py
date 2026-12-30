#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""用当前结论筛选最近一个月（11-11 ~ 12-11）的段首信号，输出起涨点候选。"""
import re, json, time, urllib.request, sqlite3, os
import pandas as pd, numpy as np

ALERT_DB = '/root/CryptoMonitor/alerts.db'
CACHE = '/root/CryptoMonitor/screen_1d_cache.json'
OUT = '/root/CryptoMonitor/screen_starts_candidates.csv'


def fetch_1d(sym, limit=160):
    url = f'https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1d&limit={limit}'
    for _ in range(3):
        try:
            with urllib.request.urlopen(url, timeout=15) as r:
                return json.load(r)
        except Exception:
            time.sleep(0.6)
    return None


def parse_msg(msg):
    msg = str(msg)
    d = {}
    m = re.search(r'幅度: ([\d.\-]+)%', msg)
    if m: d['amp'] = float(m.group(1))
    m = re.search(r'累计幅度: ([+\-][\d.]+)%', msg)
    if m: d['cum'] = float(m.group(1))
    m = re.search(r'放量: ([\d.]+)x', msg)
    if m: d['volx'] = float(m.group(1))
    m = re.search(r'资金配合: (.*?) \(OI窗口\)', msg)
    if m: d['oi'] = m.group(1).strip()
    m = re.search(r'持仓变化: .*?([+\-][\d.]+)%', msg)
    if m: d['oi_chg'] = float(m.group(1))
    return d


def main():
    conn = sqlite3.connect(ALERT_DB)
    df = pd.read_sql("SELECT id,symbol,timestamp,signal_type,price_at_alert,message FROM alerts "
                     "WHERE timestamp>='2026-11-11' AND timestamp<='2026-12-11 23:59' "
                     "AND priority='urgent' AND price_at_alert IS NOT NULL ORDER BY symbol,timestamp", conn)
    df['t'] = pd.to_datetime(df['timestamp'])
    df['gap'] = df.groupby('symbol')['t'].diff().dt.total_seconds() / 3600
    seg = df[df['gap'].isna() | (df['gap'] > 12)].copy()
    seg = seg[seg['signal_type'].isin(['🚀暴涨3m', '🚀暴涨', '📈爬升', '📉阴跌'])]
    p = seg['message'].apply(parse_msg)
    seg['amp'] = p.apply(lambda x: x.get('amp', 0.0))
    seg['cum'] = p.apply(lambda x: x.get('cum', 0.0))
    seg['volx'] = p.apply(lambda x: x.get('volx', 0.0))
    seg['oi'] = p.apply(lambda x: x.get('oi', ''))
    print(f'段首多头类信号 {len(seg)} 条，币种 {seg["symbol"].nunique()}', flush=True)

    # 1d cache
    cache = json.load(open(CACHE)) if os.path.exists(CACHE) else {}
    syms = sorted(seg['symbol'].unique())
    for i, s in enumerate(syms):
        if s in cache: continue
        d = fetch_1d(s)
        cache[s] = d if d else []
        if i % 50 == 0:
            print(f'  fetch {i}/{len(syms)} {s}', flush=True)
            json.dump(cache, open(CACHE, 'w'))
        time.sleep(0.08)
    json.dump(cache, open(CACHE, 'w'))

    rows = []
    for _, r in seg.iterrows():
        bars = cache.get(r['symbol']) or []
        if len(bars) < 40: continue
        b = pd.DataFrame(bars, columns=['t','o','h','l','c','v','ct','qv','n','tb','tq','ig'])
        b['t'] = pd.to_datetime(b['t'], unit='ms', utc=True).dt.tz_localize(None)
        for c in ['o','h','l','c','v']: b[c] = b[c].astype(float)
        sig = pd.Timestamp(r['t']).tz_localize('Asia/Shanghai').tz_convert('UTC').tz_localize(None)
        pre = b[b['t'] < sig.floor('D')].tail(90)
        if len(pre) < 40: continue
        px = float(r['price_at_alert'])
        last = pre.tail(60); hi = last['h'].max(); lo = last['l'].min()
        pos60 = (px - lo) / (hi - lo) * 100 if hi > lo else np.nan
        dist60 = (px / hi - 1) * 100
        l20 = pre.tail(20); range20 = (l20['h'].max() - l20['l'].min()) / px * 100
        p7 = pre['h'].rolling(7).max() / pre['l'].rolling(7).min() - 1
        pump90 = p7.max() * 100
        vol_dry = pre['v'].tail(5).mean() / pre['v'].tail(25).head(20).mean()
        rows.append(dict(id=r['id'], symbol=r['symbol'], time=r['timestamp'], type=r['signal_type'], px=px,
                         pos60=pos60, dist60=dist60, range20=range20, pump90=pump90, vol_dry=vol_dry,
                         amp=r['amp'], cum=r['cum'], volx=r['volx'], oi=r['oi']))
    F = pd.DataFrame(rows)
    F.to_csv('/root/CryptoMonitor/screen_starts_features.csv', index=False)
    print(f'特征完成 {len(F)}', flush=True)

    oi_up = F['oi'].str.contains('吸筹', na=False)
    low = (F['pos60'] <= 30) & (F['dist60'] <= -35) & (F['pump90'] >= 50) & (
        ((F['type'] == '🚀暴涨3m') & (F['volx'] >= 3) & (F['amp'] <= 5)) |
        ((F['type'] == '🚀暴涨') & (F['amp'] <= 8)) |
        ((F['type'] == '📈爬升') & (F['vol_dry'] <= 1.2) & oi_up)
    )
    bo = (F['pos60'] >= 95) & (F['range20'] <= 25) & (F['volx'] >= 3) & (F['amp'] <= 5)
    bottom = (F['type'] == '📉阴跌') & (F['pos60'] <= 15) & (F['dist60'] <= -60) & (F['pump90'] >= 100) & oi_up
    mask = low | bo | bottom
    C = F[mask].copy()
    C['bucket'] = np.select([low[mask], bo[mask]], ['A低位', 'B突破'], default='C底部阴跌')
    # 评分
    def score(x):
        s = 0
        s += max(0, 35 - x['pos60']) * 0.5
        s += min(100, max(0, -x['dist60'])) * 0.2
        s += min(300, x['pump90']) * 0.05
        s += max(0, 1.3 - x['vol_dry']) * 10
        s += min(50, x['volx']) * 0.3
        if '吸筹' in str(x['oi']): s += 8
        if x['bucket'] == 'C底部阴跌': s += 5
        return s
    C['score'] = C.apply(score, axis=1)
    # 同币 72h 内只留最早一条
    C['t'] = pd.to_datetime(C['time'])
    kept = []
    for sym, g in C.sort_values(['symbol', 't']).groupby('symbol'):
        last = None
        for _, row in g.iterrows():
            if last is None or (row['t'] - last) > pd.Timedelta(hours=72):
                kept.append(row); last = row['t']
    C = pd.DataFrame(kept)
    C = C.sort_values('score', ascending=False)
    C.to_csv(OUT, index=False)
    print(f'\n候选 {len(C)} 条 -> {OUT}')
    print(C[['id','symbol','time','type','px','pos60','dist60','pump90','vol_dry','volx','oi','bucket','score']].head(60).round(1).to_string(index=False))


if __name__ == '__main__':
    main()
