#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""用 100 个已标注样本测试不同出场：止损宽度、杠杆、base low、止损后重入。"""
import sqlite3, datetime as dt, argparse
import pandas as pd, numpy as np

TZ = dt.timezone(dt.timedelta(hours=8))
PRINCIPAL = 10.0
FEE_RATE = 0.0004
ARM_PCT = 0.20
TRAIL_RATIO = 0.70
HOLD_DAYS = 30


def to_ms(ts):
    ts = pd.Timestamp(ts)
    if ts.tzinfo is None:
        ts = ts.tz_localize('Asia/Shanghai')
    return int(ts.tz_convert('UTC').timestamp() * 1000)


def get_bars(conn, symbol, start_ms, end_ms):
    return conn.execute(
        "SELECT open_time_ms,open,high,low,close FROM klines WHERE symbol=? AND interval='5m' AND open_time_ms>? AND open_time_ms<=? ORDER BY open_time_ms",
        (symbol, start_ms, end_ms)).fetchall()


def exit_calc(entry, px, t, reason, lev):
    notional = PRINCIPAL * lev
    gross = notional * (px / entry - 1)
    fee = (notional + notional * px / entry) * FEE_RATE
    net = gross - fee
    if net < -PRINCIPAL:
        net = -PRINCIPAL
    return dict(exit=px, exit_time=dt.datetime.fromtimestamp(t / 1000, TZ),
                reason=reason, net=net, exit_pct=(px / entry - 1) * 100)


def simulate(bars, entry, stop_price, lev):
    if not bars:
        return None
    liq = entry * (1 - 1.0 / lev) if lev > 1 else 0.0
    peak = entry
    armed = False
    for b in bars:
        t, o, h, l, c = b
        eff_stop = max(stop_price, liq) if liq > 0 else stop_price
        if l <= eff_stop:
            px = o if o < eff_stop else eff_stop
            reason = '爆仓' if (liq > 0 and eff_stop == liq and px <= liq) else '止损'
            return exit_calc(entry, px, t, reason, lev)
        if h > peak:
            peak = h
        if not armed and h >= entry * (1 + ARM_PCT):
            armed = True
        if armed:
            trail = max(entry, peak * TRAIL_RATIO)
            if l <= trail:
                px = o if o < trail else trail
                return exit_calc(entry, px, t, '移动止盈', lev)
    return exit_calc(entry, bars[-1][4], bars[-1][0], '到期收盘', lev)


def base_low(conn1d, symbol, day, n=10):
    rows = conn1d.execute(
        "SELECT low FROM klines_1d WHERE symbol=? AND open_time_ms<? ORDER BY open_time_ms DESC LIMIT ?",
        (symbol, to_ms(day), n)).fetchall()
    return min(r[0] for r in rows) if rows else None


def next_alert(conn, symbol, after_dt, days=7):
    rows = conn.execute(
        "SELECT timestamp,price_at_alert FROM alerts WHERE symbol=? AND timestamp>? AND price_at_alert IS NOT NULL ORDER BY timestamp LIMIT 1",
        (symbol, after_dt.strftime('%Y-%m-%d %H:%M:%S'))).fetchall()
    if not rows:
        return None
    ts, px = rows[0]
    t = pd.Timestamp(ts)
    if t.tzinfo is None:
        t = t.tz_localize('Asia/Shanghai')
    if (t - pd.Timestamp(after_dt).tz_localize('Asia/Shanghai')).days > days:
        return None
    return t, float(px)


def run_one(conn, conn1d, conn_alerts, symbol, entry_time, entry_px, stop_kind, lev, reentry_max):
    """返回一笔交易的总 net（含重入），以及明细。"""
    trades = []
    t0 = pd.Timestamp(entry_time)
    if t0.tzinfo is None:
        t0 = t0.tz_localize('Asia/Shanghai')
    cur_t, cur_px = t0, entry_px
    for k in range(reentry_max + 1):
        start_ms = to_ms(cur_t)
        end_ms = start_ms + HOLD_DAYS * 86400 * 1000
        bars = get_bars(conn, symbol, start_ms, end_ms)
        if not bars:
            break
        if stop_kind == 'base':
            day = cur_t.tz_convert('Asia/Shanghai') if cur_t.tzinfo else cur_t
            bl = base_low(conn1d, symbol, day)
            stop = max(bl, cur_px * 0.65) if bl else cur_px * 0.8
            if stop >= cur_px * 0.95:
                stop = cur_px * 0.8
        else:
            stop = cur_px * (1 - float(stop_kind))
        r = simulate(bars, cur_px, stop, lev)
        if not r:
            break
        r.update(symbol=symbol, entry_time=str(cur_t), entry=cur_px, stop=stop, leg=k)
        trades.append(r)
        if k < reentry_max and r['reason'] == '止损':
            na = next_alert(conn_alerts, symbol, r['exit_time'].astimezone(TZ).replace(tzinfo=None))
            if not na:
                break
            cur_t, cur_px = na
        else:
            break
    if not trades:
        return None
    return dict(symbol=symbol, label=None, entry_time=str(t0), entry=entry_px,
                net=sum(x['net'] for x in trades), n_trades=len(trades),
                reasons='|'.join(x['reason'] for x in trades),
                exits='|'.join(f"{x['exit_pct']:+.1f}%" for x in trades))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--labels', default='/root/CryptoMonitor/labeled_100_features.csv')
    ap.add_argument('--out', default='/root/CryptoMonitor/exit_lab_results.csv')
    args = ap.parse_args()
    lab = pd.read_csv(args.labels)
    lab = lab.dropna(subset=['entry'])
    conn = sqlite3.connect('/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3')
    conn1d = sqlite3.connect('/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3')
    conn_alerts = sqlite3.connect('/root/CryptoMonitor/alerts.db')
    scenarios = [
        ('10x -10% 无重入', '0.10', 10, 0),
        ('3x -20% 无重入', '0.20', 3, 0),
        ('3x -30% 无重入', '0.30', 3, 0),
        ('3x base_low 无重入', 'base', 3, 0),
        ('1x -20% 无重入', '0.20', 1, 0),
        ('3x -20% 重入2次', '0.20', 3, 2),
        ('3x base_low 重入2次', 'base', 3, 2),
        ('3x -30% 重入2次', '0.30', 3, 2),
    ]
    allrows = []
    for name, stop_kind, lev, re in scenarios:
        rows = []
        for _, r in lab.iterrows():
            out = run_one(conn, conn1d, conn_alerts, r['symbol'], r['entry_time'], float(r['entry']), stop_kind, lev, re)
            if out:
                out['label'] = r['label']
                out['scenario'] = name
                rows.append(out)
        df = pd.DataFrame(rows)
        allrows.append(df)
        print(f"\n===== {name} =====")
        g = df.groupby('label')['net'].agg(['count', 'sum', 'mean'])
        g['win%'] = df.groupby('label')['net'].apply(lambda s: (s > 0).mean() * 100)
        g['stop%'] = df.groupby('label')['reasons'].apply(lambda s: s.str.contains('止损|爆仓').mean() * 100)
        print(g.round(2).to_string())
        print(f"总计: n={len(df)} 净利={df['net'].sum():+.1f} 均值={df['net'].mean():+.2f} 胜率={(df['net']>0).mean()*100:.1f}%")
    pd.concat(allrows).to_csv(args.out, index=False)
    print(f"\n明细已存 {args.out}")


if __name__ == '__main__':
    main()
