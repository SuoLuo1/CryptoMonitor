#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""在全样本上测试新出场（30天持有+移动止盈），按不同筛选条件分组。"""
import sys, sqlite3
import pandas as pd

sys.path.insert(0, '/root/CryptoMonitor')
from exit_lab import run_one

FEAT = '/root/CryptoMonitor/entry_features_all.csv'
DB = '/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3'

filters = {
    'A15 低位+深回撤+妖史+量1.5': lambda d: (d['pos60'] <= 40) & (d['dist60'] <= -40) & (d['max7pump90'] >= 50) & (d['vol_surge_1h'] >= 1.5),
    'A25 同上量2.5': lambda d: (d['pos60'] <= 40) & (d['dist60'] <= -40) & (d['max7pump90'] >= 50) & (d['vol_surge_1h'] >= 2.5),
    '严格起涨点': lambda d: (d['pos60'] <= 30) & (d['dist60'] <= -60) & (d['max7pump90'] >= 100) & (d['vol_surge_1h'] >= 3),
    'B突破': lambda d: (d['pos60'] >= 70) & (d['range20'] <= 50) & (d['vol_surge_1h'] >= 5) & (d['max7pump90'] >= 30),
    '严格|B': lambda d: (((d['pos60'] <= 30) & (d['dist60'] <= -60) & (d['max7pump90'] >= 100) & (d['vol_surge_1h'] >= 3)) | ((d['pos60'] >= 70) & (d['range20'] <= 50) & (d['vol_surge_1h'] >= 5) & (d['max7pump90'] >= 30))),
}
scenarios = [('10x -10%', '0.10', 10), ('3x -20%', '0.20', 3), ('3x base_low', 'base', 3)]

df = pd.read_csv(FEAT)
conn = sqlite3.connect(DB)
conn1d = sqlite3.connect(DB)
allrows = []
for fname, f in filters.items():
    sub = df[f(df)].copy()
    print(f"\n########## {fname}: {len(sub)} 笔 ##########", flush=True)
    for sname, stop_kind, lev in scenarios:
        rows = []
        for _, r in sub.iterrows():
            out = run_one(conn, conn1d, None, r['symbol'], r['entry_time'], float(r['entry_price']), stop_kind, lev, 0)
            if out:
                out['month'] = str(r['month']); out['filter'] = fname; out['scenario'] = sname
                rows.append(out)
        if not rows:
            print(f"{sname}: 无数据", flush=True); continue
        d = pd.DataFrame(rows)
        allrows.append(d)
        n = len(d); s = d['net'].sum(); s1 = s - d['net'].max(); s2 = s - d['net'].nlargest(2).sum()
        mon = d.groupby('month')['net'].sum()
        print(f"{sname:<12} n={n:>4} 净利={s:>9.1f} 去最大1={s1:>9.1f} 去前2={s2:>9.1f} 均值={d['net'].mean():>7.2f} 胜率={(d['net']>0).mean()*100:>5.1f}% 止损爆仓={d['reasons'].str.contains('止损|爆仓').mean()*100:>5.1f}%  " + " ".join(f"{k[-2:]}月{mon.get(k,0):>+8.0f}" for k in ['2026-09', '2026-10', '2026-11']), flush=True)
out = pd.concat(allrows)
out.to_csv('/root/CryptoMonitor/exit_lab_full_results.csv', index=False)
print(f"\n明细 {len(out)} 行 -> exit_lab_full_results.csv")
