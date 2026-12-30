#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""按代币 / 按 12h 段区间回测（段首入场，B 口径）。

口径（与主人 11-28 确认）：
  1. 每个币的 urgent 信号按时间排序，相邻间隔 >12h 切段。
  2. 每段只在【段首信号】入场一笔，段内第 2、3... 条不建仓。
  3. 区间 = [本段首条, 下一段首条)；没有下一段则到 --end。
  4. 区间内：
       - 10x 杠杆：价格 <= entry*0.9 且发生在武装(+20%)之前 → 爆仓，亏 10U 封顶。
       - peak >= entry*1.2 武装；武装后若 low 回到 entry → 保本止损（exit=entry）。
       - 武装后没有回到 entry → 直接用 max(entry, peak*0.70) 估算出场（B 口径）。
       - 从未武装且未爆仓 → 区间末收盘价出场。
  5. peak*70% 是事后估算，不是可挂单价格；脚本额外输出
     touched_70pct（峰值之后是否真的摸到过 peak*70%）供判断可执行性。
  6. 手续费双边 0.04%；10U 保证金 x 10x = 100U 名义。

只用标准库；K 线来自 Binance USDⓈ-M Futures REST，落 SQLite 缓存。
"""
import argparse
import csv
import datetime as dt
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict

TZ = dt.timezone(dt.timedelta(hours=8))
BASE = "https://fapi.binance.com"
MIN_MS = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000}
SILENT_HOURS = 12.0
LONG_TYPES = {"🚀暴涨", "🚀暴涨3m", "📈爬升"}
PRINCIPAL = 10.0
LEVERAGE = 10.0
NOTIONAL = PRINCIPAL * LEVERAGE
FEE_RATE = 0.0004
ARM_PCT = 0.20
EXIT_RATIO = 0.70


def parse_db_dt(s):
    return dt.datetime.strptime(str(s)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)


def load_segments(db, start, end, long_only=True):
    conn = sqlite3.connect(db)
    rows = conn.execute(
        """SELECT symbol, timestamp, signal_type, price_at_alert
             FROM alerts
            WHERE priority='urgent' AND price_at_alert IS NOT NULL
            ORDER BY symbol, timestamp, id"""
    ).fetchall()
    conn.close()
    by_sym = defaultdict(list)
    for sym, ts, stype, price in rows:
        try:
            t = parse_db_dt(ts)
            p = float(price)
        except (TypeError, ValueError):
            continue
        if p > 0:
            by_sym[str(sym).strip().upper()].append((t, str(stype or ""), p))

    segs_by_sym = {}
    for sym, recs in by_sym.items():
        recs.sort(key=lambda x: x[0])
        segs, cur = [], [recs[0]]
        for prev, nxt in zip(recs, recs[1:]):
            if (nxt[0] - prev[0]).total_seconds() > SILENT_HOURS * 3600:
                segs.append(cur)
                cur = [nxt]
            else:
                cur.append(nxt)
        segs.append(cur)
        segs_by_sym[sym] = segs

    intervals = []
    for sym, segs in segs_by_sym.items():
        for i, seg in enumerate(segs):
            first_t = seg[0][0]
            if first_t < start or first_t > end:
                continue
            reset_t = segs[i + 1][0][0] if i + 1 < len(segs) else end
            if reset_t <= first_t:
                continue
            if long_only and seg[0][1] not in LONG_TYPES:
                continue
            intervals.append({
                "symbol": sym,
                "seg_idx": i,
                "entry_time": first_t,
                "entry_price": seg[0][2],
                "signal_type": seg[0][1],
                "seg_signals": len(seg),
                "reset_time": reset_t,
                "reset_price_alert": (segs[i + 1][0][2] if i + 1 < len(segs) else None),
            })
    intervals.sort(key=lambda x: (x["symbol"], x["entry_time"]))
    return intervals


def http_json(url, retries=5, timeout=20):
    last = None
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={
            "User-Agent": "CryptoMonitor-IntervalBacktest/1.0",
            "Accept": "application/json",
        })
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:200]
            last = RuntimeError(f"HTTP {exc.code}: {detail}")
            if exc.code not in (418, 429, 500, 502, 503, 504):
                raise last
            retry_after = exc.headers.get("Retry-After")
            try:
                wait = min(max(float(retry_after), 1.0), 60.0) if retry_after else min(2 ** attempt, 20)
            except ValueError:
                wait = min(2 ** attempt, 20)
            time.sleep(wait)
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(min(2 ** attempt, 16))
    raise RuntimeError(f"请求失败: {last}")


def fetch_klines(symbol, interval, start_ms, end_ms, delay):
    step = MIN_MS[interval]
    out = []
    cur = start_ms
    while cur <= end_ms:
        q = urllib.parse.urlencode({
            "symbol": symbol, "interval": interval,
            "startTime": cur, "endTime": end_ms, "limit": 1500,
        })
        data = http_json(f"{BASE}/fapi/v1/klines?{q}")
        if not isinstance(data, list) or not data:
            break
        out.extend(data)
        nxt = int(data[-1][0]) + step
        if nxt <= cur:
            break
        cur = nxt
        if len(data) < 1500:
            break
        time.sleep(delay)
    return out


def cache_db(path):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("""CREATE TABLE IF NOT EXISTS klines (
        symbol TEXT NOT NULL, interval TEXT NOT NULL, open_time_ms INTEGER NOT NULL,
        open REAL, high REAL, low REAL, close REAL,
        PRIMARY KEY(symbol, interval, open_time_ms))""")
    conn.commit()
    return conn


def get_bars(conn, symbol, interval, start_ms, end_ms, delay):
    have = [r[0] for r in conn.execute(
        "SELECT open_time_ms FROM klines WHERE symbol=? AND interval=? AND open_time_ms BETWEEN ? AND ? ORDER BY open_time_ms",
        (symbol, interval, start_ms, end_ms))]
    step = MIN_MS[interval]
    gaps = []
    cursor = start_ms
    for ts in have:
        if ts > cursor:
            gaps.append((cursor, ts - step))
        cursor = ts + step
    if cursor <= end_ms:
        gaps.append((cursor, end_ms))
    for a, b in gaps:
        if b < a:
            continue
        rows = fetch_klines(symbol, interval, a, b, delay)
        if rows:
            conn.executemany(
                "INSERT OR REPLACE INTO klines(symbol,interval,open_time_ms,open,high,low,close) VALUES(?,?,?,?,?,?,?)",
                [(symbol, interval, int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])) for r in rows])
            conn.commit()
        time.sleep(delay)
    return conn.execute(
        "SELECT open_time_ms,open,high,low,close FROM klines WHERE symbol=? AND interval=? AND open_time_ms BETWEEN ? AND ? ORDER BY open_time_ms",
        (symbol, interval, start_ms, end_ms)).fetchall()


def fee_of(entry, exit_price):
    return (NOTIONAL + NOTIONAL * exit_price / entry) * FEE_RATE


def analyze(interval_row, bars, entry):
    """返回区间结果。bars 已排除信号所在 bar。"""
    if not bars:
        return {"ok": False, "reason": "无完整 K 线"}
    highs = [float(b[2]) for b in bars]
    lows = [float(b[3]) for b in bars]
    closes = [float(b[4]) for b in bars]
    peak = max(highs)
    peak_idx = highs.index(peak)
    arm_idx = next((i for i, h in enumerate(highs) if h >= entry * (1 + ARM_PCT)), None)

    # 爆仓线
    liq_price = entry * (1 - 1.0 / LEVERAGE)
    liq_idx = None
    check_until = arm_idx if arm_idx is not None else len(bars)
    for i in range(check_until):
        if lows[i] <= liq_price:
            liq_idx = i
            break
    # 同一根里既武装又跌破爆仓线：保守按爆仓
    if arm_idx is not None and lows[arm_idx] <= liq_price:
        liq_idx = arm_idx

    if liq_idx is not None:
        exit_price = liq_price
        reason = "爆仓(-10%)"
        exit_idx = liq_idx
        net = -PRINCIPAL - fee_of(entry, exit_price)
        exit_time = dt.datetime.fromtimestamp(int(bars[exit_idx][0]) / 1000, TZ)
        return dict(ok=True, peak=peak, peak_time=dt.datetime.fromtimestamp(int(bars[peak_idx][0]) / 1000, TZ),
                    peak_pct=(peak / entry - 1) * 100, arm_time=None, armed=False,
                    min_low_after_arm=None, exit_time=exit_time, exit_price=exit_price,
                    exit_pct=(exit_price / entry - 1) * 100, exit_reason=reason,
                    gross=net + fee_of(entry, exit_price), fee=fee_of(entry, exit_price),
                    net=net, touched_70=None, n_bars=len(bars))

    if arm_idx is not None:
        arm_time = dt.datetime.fromtimestamp(int(bars[arm_idx][0]) / 1000, TZ)
        # 武装后（含武装那根，保守）是否回到入场价
        after = lows[arm_idx:]
        min_after = min(after)
        if min_after <= entry:
            exit_price = entry
            reason = "保本止损(回到入场价)"
            exit_idx = next(i for i in range(arm_idx, len(bars)) if lows[i] <= entry)
            net = -fee_of(entry, exit_price)
            touched_70 = None
        else:
            exit_price = max(entry, peak * EXIT_RATIO)
            reason = "peak×70%估算"
            net = NOTIONAL * (exit_price / entry - 1) - fee_of(entry, exit_price)
            # 峰值之后是否真的摸到过 0.7*peak（可执行性检查）
            if exit_price > entry:
                touched_70 = any(l <= peak * EXIT_RATIO for l in lows[peak_idx:])
            else:
                touched_70 = None
            exit_idx = None
        exit_time = (dt.datetime.fromtimestamp(int(bars[exit_idx][0]) / 1000, TZ)
                     if exit_idx is not None else None)
        return dict(ok=True, peak=peak, peak_time=dt.datetime.fromtimestamp(int(bars[peak_idx][0]) / 1000, TZ),
                    peak_pct=(peak / entry - 1) * 100, arm_time=arm_time, armed=True,
                    min_low_after_arm=min_after, exit_time=exit_time, exit_price=exit_price,
                    exit_pct=(exit_price / entry - 1) * 100, exit_reason=reason,
                    gross=NOTIONAL * (exit_price / entry - 1), fee=fee_of(entry, exit_price),
                    net=net, touched_70=touched_70, n_bars=len(bars))

    # 未武装、未爆仓
    exit_price = closes[-1]
    reason = "区间末收盘(未武装)"
    net = NOTIONAL * (exit_price / entry - 1) - fee_of(entry, exit_price)
    exit_time = dt.datetime.fromtimestamp(int(bars[-1][0]) / 1000, TZ)
    return dict(ok=True, peak=peak, peak_time=dt.datetime.fromtimestamp(int(bars[peak_idx][0]) / 1000, TZ),
                peak_pct=(peak / entry - 1) * 100, arm_time=None, armed=False,
                min_low_after_arm=None, exit_time=exit_time, exit_price=exit_price,
                exit_pct=(exit_price / entry - 1) * 100, exit_reason=reason,
                gross=NOTIONAL * (exit_price / entry - 1), fee=fee_of(entry, exit_price),
                net=net, touched_70=None, n_bars=len(bars))


def main():
    global LEVERAGE, NOTIONAL
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="/root/CryptoMonitor/alerts.db")
    ap.add_argument("--start", default="2026-09-19 00:00:00")
    ap.add_argument("--end", default="2026-11-13 00:00:00")
    ap.add_argument("--interval", default="15m", choices=list(MIN_MS))
    ap.add_argument("--cache", default="/root/CryptoMonitor/backtest_interval/klines.sqlite3")
    ap.add_argument("--out-dir", default="/root/CryptoMonitor/backtest_interval")
    ap.add_argument("--delay", type=float, default=0.12)
    ap.add_argument("--leverage", type=float, default=10.0)
    ap.add_argument("--all-directions", action="store_true", help="默认只做多信号；加此参数才把所有方向当多单")
    ap.add_argument("--limit-symbols", type=int, default=0)
    ap.add_argument("--symbols", default="", help="逗号分隔，只跑这些币")
    args = ap.parse_args()

    LEVERAGE = args.leverage
    NOTIONAL = PRINCIPAL * LEVERAGE
    start = dt.datetime.fromisoformat(args.start).replace(tzinfo=TZ)
    end = dt.datetime.fromisoformat(args.end).replace(tzinfo=TZ)
    os.makedirs(args.out_dir, exist_ok=True)
    intervals = load_segments(args.db, start, end, long_only=not args.all_directions)
    if args.symbols:
        wanted = {s.strip().upper() for s in args.symbols.split(",") if s.strip()}
        intervals = [x for x in intervals if x["symbol"] in wanted]
    by_sym = defaultdict(list)
    for x in intervals:
        by_sym[x["symbol"]].append(x)
    syms = sorted(by_sym)
    if args.limit_symbols:
        syms = syms[: args.limit_symbols]
    print(f"区间 {len(intervals)} 个 / 币种 {len(by_sym)} 个（本次跑 {len(syms)} 个）", flush=True)

    conn = cache_db(args.cache)
    out_path = os.path.join(args.out_dir, "intervals.csv")
    fields = ["symbol", "seg_idx", "entry_time", "entry_price", "reset_time", "reset_price",
              "hold_hours", "signal_type", "seg_signals", "peak", "peak_time", "peak_pct",
              "armed", "arm_time", "min_low_after_arm", "exit_time", "exit_price", "exit_pct",
              "exit_reason", "gross", "fee", "net", "touched_70pct", "n_bars", "error"]
    fh = open(out_path, "w", encoding="utf-8-sig", newline="")
    writer = csv.DictWriter(fh, fieldnames=fields)
    writer.writeheader()
    fh.flush()

    done = 0
    ok = 0
    skipped = 0
    t0 = time.time()
    for si, sym in enumerate(syms, 1):
        rows = by_sym[sym]
        min_ms = min(int(r["entry_time"].timestamp() * 1000) for r in rows)
        # 从 entry 所在 bar 的下一根开始
        step = MIN_MS[args.interval]
        first_ms = (min_ms // step + 1) * step
        max_ms = max(int(r["reset_time"].timestamp() * 1000) for r in rows)
        try:
            bars_all = get_bars(conn, sym, args.interval, first_ms, max_ms, args.delay)
        except Exception as exc:  # noqa: BLE001
            for r in rows:
                skipped += 1
                writer.writerow({**base_row(r), "error": f"K线失败: {exc}"})
            fh.flush()
            print(f"[{si}/{len(syms)}] {sym} K线失败 {exc}", flush=True)
            continue
        by_ts = {int(b[0]): b for b in bars_all}
        ts_sorted = sorted(by_ts)
        import bisect
        for r in rows:
            entry_ms = int(r["entry_time"].timestamp() * 1000)
            reset_ms = int(r["reset_time"].timestamp() * 1000)
            start_i = bisect.bisect_left(ts_sorted, (entry_ms // step + 1) * step)
            end_i = bisect.bisect_left(ts_sorted, reset_ms)
            bars = [by_ts[t] for t in ts_sorted[start_i:end_i]]
            entry = r["entry_price"]
            base = base_row(r)
            if not bars:
                skipped += 1
                writer.writerow({**base, "error": "区间内无 K 线"})
                continue
            res = analyze(r, bars, entry)
            if not res.get("ok"):
                skipped += 1
                writer.writerow({**base, "error": res.get("reason", "unknown")})
                continue
            reset_close = float(bars[-1][4])
            row = {
                **base,
                "reset_price": reset_close,
                "hold_hours": round((r["reset_time"] - r["entry_time"]).total_seconds() / 3600, 4),
                "peak": res["peak"], "peak_time": res["peak_time"].strftime("%Y-%m-%d %H:%M:%S"),
                "peak_pct": round(res["peak_pct"], 4),
                "armed": res["armed"],
                "arm_time": res["arm_time"].strftime("%Y-%m-%d %H:%M:%S") if res["arm_time"] else "",
                "min_low_after_arm": ("" if res["min_low_after_arm"] is None else res["min_low_after_arm"]),
                "exit_time": res["exit_time"].strftime("%Y-%m-%d %H:%M:%S") if res["exit_time"] else "",
                "exit_price": res["exit_price"], "exit_pct": round(res["exit_pct"], 4),
                "exit_reason": res["exit_reason"],
                "gross": round(res["gross"], 8), "fee": round(res["fee"], 8), "net": round(res["net"], 8),
                "touched_70pct": ("" if res["touched_70"] is None else res["touched_70"]),
                "n_bars": res["n_bars"], "error": "",
            }
            writer.writerow(row)
            ok += 1
        fh.flush()
        done += 1
        if si % 10 == 0 or si == len(syms):
            print(f"[{si}/{len(syms)}] {sym} 完成 | 有效 {ok} 跳过 {skipped} | {time.time()-t0:.0f}s", flush=True)
    fh.close()
    conn.close()

    # 汇总
    summarize(out_path, os.path.join(args.out_dir, "summary.csv"))
    print(f"完成：有效 {ok}，跳过 {skipped}，耗时 {time.time()-t0:.0f}s", flush=True)
    print(f"明细：{out_path}", flush=True)
    return 0


def base_row(r):
    return {
        "symbol": r["symbol"], "seg_idx": r["seg_idx"],
        "entry_time": r["entry_time"].strftime("%Y-%m-%d %H:%M:%S"),
        "entry_price": r["entry_price"],
        "reset_time": r["reset_time"].strftime("%Y-%m-%d %H:%M:%S"),
        "signal_type": r["signal_type"], "seg_signals": r["seg_signals"],
    }


def summarize(path, out):
    rows = list(csv.DictReader(open(path, encoding="utf-8-sig")))
    good = [r for r in rows if not r.get("error")]
    import statistics as st
    fields = ["scope", "n", "win_rate_pct", "total_net", "avg_net", "median_net",
              "liq", "breakeven", "peak70", "reset", "avg_hold_h", "top1_removed_net"]
    out_rows = []

    def agg(name, rs):
        if not rs:
            return
        nets = [float(r["net"]) for r in rs]
        s = sorted(nets, reverse=True)
        out_rows.append({
            "scope": name, "n": len(rs),
            "win_rate_pct": round(sum(1 for x in nets if x > 0) / len(nets) * 100, 2),
            "total_net": round(sum(nets), 4), "avg_net": round(st.mean(nets), 4),
            "median_net": round(st.median(nets), 4),
            "liq": sum(1 for r in rs if r["exit_reason"].startswith("爆仓")),
            "breakeven": sum(1 for r in rs if r["exit_reason"].startswith("保本")),
            "peak70": sum(1 for r in rs if r["exit_reason"].startswith("peak")),
            "reset": sum(1 for r in rs if r["exit_reason"].startswith("区间末")),
            "avg_hold_h": round(st.mean(float(r["hold_hours"]) for r in rs), 2),
            "top1_removed_net": round(sum(nets) - s[0], 4),
        })

    agg("ALL", good)
    by_sym = defaultdict(list)
    for r in good:
        by_sym[r["symbol"]].append(r)
    for sym in sorted(by_sym, key=lambda s: -sum(float(x["net"]) for x in by_sym[s])):
        agg(sym, by_sym[sym])
    with open(out, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(out_rows)
    print(f"汇总：{out}", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
