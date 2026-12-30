#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""爆仓预测分析：单因子 + 逻辑回归（9 月训练 / 10-11 月验证）。"""
import pandas as pd
import numpy as np
from scipy.optimize import minimize


def auc(y, p):
    y = np.asarray(y)
    p = np.asarray(p)
    order = np.argsort(p)
    ranks = np.empty(len(p))
    ranks[order] = np.arange(1, len(p) + 1)
    n1 = y.sum()
    n0 = len(y) - n1
    if n1 == 0 or n0 == 0:
        return float("nan")
    return (ranks[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)


def main():
    df = pd.read_csv('/root/CryptoMonitor/backtest_interval_5m/features.csv')
    df = df[df['signal_type'].isin(['🚀暴涨','🚀暴涨3m','📈爬升'])].copy()
    df['liq'] = df['liq'].astype(str).str.lower().eq('true').astype(int)
    df['month'] = df['entry_time'].str[:7]
    num = ['wave', 'days_since_first', 'n7d', 'n30d', 'prev_wave_gain', 'prev_wave_len',
           'gap_prev_wave_h', 'run_up_7d', 'run_up_30d', 'dist_30d_high', 'pos_30d_range',
           'days_since_30d_high', 'vol_ratio_1d_7d', 'funding_7d_pct', 'funding_30d_pct',
           'funding_last_pctile', 'hour']
    for c in num:
        df[c] = pd.to_numeric(df[c], errors='coerce')
    top = df['signal_type'].value_counts().head(8).index.tolist()
    for t in top:
        df['st_' + t] = (df['signal_type'] == t).astype(float)
    feat = num + ['st_' + t for t in top]

    print("总样本", len(df), "爆仓率", round(df['liq'].mean() * 100, 2), "%")
    print("\n=== 单因子五分位爆仓率 ===")
    for f in num:
        v = df[f].dropna()
        if len(v) < 500:
            continue
        groups = pd.qcut(df[f].rank(method='first'), 5, labels=False)
        rates = df.groupby(groups)['liq'].mean() * 100
        if len(rates) < 5:
            continue
        spread = rates.max() - rates.min()
        print(f"  {f:<22} spread={spread:5.1f}pp  " + " ".join(f"{x:5.1f}%" for x in rates) +
              f"  n={df[f].notna().sum()}")

    train = df[df['month'] == '2026-09'].copy()
    test = df[df['month'].isin(['2026-10', '2026-11'])].copy()
    med = train[feat].median()

    def prep(d):
        X = d[feat].fillna(med).copy()
        X['wave'] = np.log1p(X['wave'].clip(0, 30))
        X['n30d'] = np.log1p(X['n30d'].clip(0, None))
        X['prev_wave_gain'] = X['prev_wave_gain'].clip(-20, 500)
        X['gap_prev_wave_h'] = np.log1p(X['gap_prev_wave_h'].clip(0, None))
        return X.values

    Xtr = prep(train); ytr = train['liq'].values
    Xte = prep(test); yte = test['liq'].values
    mu = Xtr.mean(0); sd = Xtr.std(0) + 1e-9
    Xtr = (Xtr - mu) / sd
    Xte = (Xte - mu) / sd

    def loss(w, X, y, lam=1.0):
        z = X @ w
        p = 1 / (1 + np.exp(-np.clip(z, -30, 30)))
        return -np.mean(y * np.log(p + 1e-12) + (1 - y) * np.log(1 - p + 1e-12)) + lam * np.sum(w[1:] ** 2) / len(y)

    w0 = np.zeros(Xtr.shape[1] + 1)
    res = minimize(lambda w: loss(w, np.c_[np.ones(len(Xtr)), Xtr], ytr, 1.0), w0,
                   method='L-BFGS-B', options={'maxiter': 800})
    ptr = 1 / (1 + np.exp(-(np.c_[np.ones(len(Xtr)), Xtr] @ res.x)))
    pte = 1 / (1 + np.exp(-(np.c_[np.ones(len(Xte)), Xte] @ res.x)))
    print(f"\n=== 逻辑回归 ===\n训练(9月): n={len(train)} 爆仓率={ytr.mean()*100:.1f}% AUC={auc(ytr, ptr):.3f}")
    print(f"验证(10-11月): n={len(test)} 爆仓率={yte.mean()*100:.1f}% AUC={auc(yte, pte):.3f}")
    print("\n标准化权重（正=更容易爆仓）:")
    for name, coef in sorted(zip(['bias'] + feat, res.x), key=lambda x: -abs(x[1])):
        print(f"  {name:<24}{coef:+.3f}")

    print("\n=== 测试集按预测爆仓概率过滤 ===")
    print(f"{'阈值':<8}{'笔数':>6}{'净利U':>10}{'均值U':>8}{'爆仓率':>8}")
    for cut in [0.12, 0.15, 0.18, 0.2, 0.22, 0.25, 0.3, 0.35, 0.4, 0.5, 0.6, 0.8]:
        m = pte < cut
        if m.sum() < 30:
            continue
        nets = test.loc[m, 'net'].values
        print(f"p<{cut:<6.2f}{m.sum():>6}{nets.sum():>10.1f}{nets.mean():>8.2f}{yte[m].mean()*100:>7.1f}%")
    print(f"{'全部':<8}{len(test):>6}{test['net'].sum():>10.1f}{test['net'].mean():>8.2f}{yte.mean()*100:>7.1f}%")

    # 规则过滤对照
    print("\n=== 规则过滤对照（全样本） ===")
    def rule(name, mask):
        rs = df[mask]
        if len(rs) < 30:
            print(f"  {name}: 样本不足"); return
        mon = rs.groupby('month')['net'].sum()
        print(f"  {name:<34} n={len(rs):>4} 净利={rs['net'].sum():>9.1f}U "
              f"均值={rs['net'].mean():>6.2f} 爆仓={rs['liq'].mean()*100:>5.1f}%  " +
              " ".join(f"{m[-2:]}月{mon.get(m,0):+.0f}" for m in ['2026-09', '2026-10', '2026-11']))
    rule('全部', df.index == df.index)
    rule('wave<=10 & dist>=-15 & 非暴涨3m',
         (df['wave'] <= 10) & (df['dist_30d_high'] >= -15) & (df['signal_type'] != '🚀暴涨3m'))
    rule('wave<=5', df['wave'] <= 5)
    rule('wave<=2', df['wave'] <= 2)
    rule('model p<0.2 (全样本拟合风险)',
         pd.Series(1 / (1 + np.exp(-(np.c_[np.ones(len(df)), (prep(df) - mu) / sd] @ res.x))), index=df.index) < 0.2)


if __name__ == '__main__':
    main()
