#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""给 interval_backtest 的每个区间打上下文标签，用于爆仓预测。

特征全部只用【入场时刻之前】的数据：
  - alerts.db 历史：wave 波次、前一波涨幅/长度、距上波间隔、7/30 天信号数、距首信号天数、信号类型、入场小时
  - Binance 1d K 线：run_up_7d/30d、离 30 日高点距离、30 日区间位置、量能比、距 30 日高点天数
  - Binance funding：近 7d/30d 累计资金费、90d 分位

输出：features.csv（一行一个区间，带 liq 标签和 net）
"""
import csv
import datetime as dt
import json
import os
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict

TZ = dt.timezone(dt.timedelta(hours=8))
BASE = "https://fapi.binance.com"
DAY_MS = 86_400_000


def parse_local(s):
    return dt.datetime.strptime(str(s)[:19], "%Y-%m-%d %H:%M:%S")


def http_json(url, retries=5, timeout=20):
    last = None
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": "CryptoMonitor-Label/1.0", "Accept": "application/json"})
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


def cache_db(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("""CREATE TABLE IF NOT EXISTS klines_1d (
        symbol TEXT NOT NULL, open_time_ms INTEGER NOT NULL,
        open REAL, high REAL, low REAL, close REAL, volume REAL,
        PRIMARY KEY(symbol, open_time_ms))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS funding (
        symbol TEXT NOT NULL, funding_time_ms INTEGER NOT NULL, rate REAL,
        PRIMARY KEY(symbol, funding_time_ms))""")
    conn.commit()
    return conn


def fetch_1d(symbol, conn, delay):
    row = conn.execute("SELECT COUNT(*) FROM klines_1d WHERE symbol=?", (symbol,)).fetchone()
    if row and row[0] >= 500:
        return
    q = urllib.parse.urlencode({"symbol": symbol, "interval": "1d", "limit": 1000})
    data = http_json(f"{BASE}/fapi/v1/klines?{q}")
    if data:
        conn.executemany(
            "INSERT OR REPLACE INTO klines_1d(symbol,open_time_ms,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)",
            [(symbol, int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])) for r in data])
        conn.commit()
    time.sleep(delay)


def fetch_funding(symbol, conn, delay):
    row = conn.execute("SELECT COUNT(*) FROM funding WHERE symbol=?", (symbol,)).fetchone()
    if row and row[0] >= 100:
        return
    q = urllib.parse.urlencode({"symbol": symbol, "limit": 1000})
    data = http_json(f"{BASE}/fapi/v1/fundingRate?{q}")
    if data:
        conn.executemany(
            "INSERT OR REPLACE INTO funding(symbol,funding_time_ms,rate) VALUES(?,?,?)",
            [(symbol, int(r["fundingTime"]), float(r["fundingRate"])) for r in data])
        conn.commit()
    time.sleep(delay)


def load_segments(db):
    conn = sqlite3.connect(db)
    rows = conn.execute("""SELECT symbol,timestamp,signal_type,price_at_alert FROM alerts
                           WHERE priority='urgent' AND price_at_alert IS NOT NULL
                           ORDER BY symbol,timestamp,id""").fetchall()
    conn.close()
    by = defaultdict(list)
    for sym, ts, stype, price in rows:
        try:
            t = parse_local(ts)
            p = float(price)
        except (TypeError, ValueError):
            continue
        if p > 0:
            by[str(sym).strip().upper()].append((t, str(stype or ""), p))
    segs_by_sym = {}
    for sym, recs in by.items():
        recs.sort(key=lambda x: x[0])
        segs, cur = [], [recs[0]]
        for a, b in zip(recs, recs[1:]):
            if (b[0] - a[0]).total_seconds() > 12 * 3600:
                segs.append(cur)
                cur = [b]
            else:
                cur.append(b)
        segs.append(cur)
        segs_by_sym[sym] = segs
    return segs_by_sym


def kline_features(conn, symbol, entry, entry_price):
    entry_utc = (entry - dt.timedelta(hours=8)).replace(tzinfo=dt.timezone.utc)
    day_start = dt.datetime(entry_utc.year, entry_utc.month, entry_utc.day, tzinfo=dt.timezone.utc)
    day_ms = int(day_start.timestamp() * 1000)
    bars = conn.execute(
        "SELECT open_time_ms,open,high,low,close,volume FROM klines_1d WHERE symbol=? AND open_time_ms<? ORDER BY open_time_ms",
        (symbol, day_ms)).fetchall()
    if len(bars) < 31:
        return {}
    # 只保留已收盘日线（bars 已按 open_time < 入场 UTC 日 0 点过滤）
    closed = [b for b in bars if b[0] < day_ms]
    if len(closed) < 31:
        return {}
    last30 = closed[-30:]
    high30 = max(float(b[2]) for b in last30)
    low30 = min(float(b[3]) for b in last30)
    high_bar = max(last30, key=lambda b: float(b[2]))
    feats = {
        "run_up_7d": (entry_price / float(closed[-8][4]) - 1) * 100 if float(closed[-8][4]) > 0 else None,
        "run_up_30d": (entry_price / float(closed[-30][4]) - 1) * 100 if float(closed[-30][4]) > 0 else None,
        "dist_30d_high": (entry_price / high30 - 1) * 100 if high30 > 0 else None,
        "pos_30d_range": ((entry_price - low30) / (high30 - low30) * 100) if high30 > low30 else None,
        "days_since_30d_high": (day_ms - int(high_bar[0])) / DAY_MS,
        "vol_ratio_1d_7d": (float(closed[-1][5]) / (sum(float(b[5]) for b in closed[-8:-1]) / 7)) if len(closed) >= 8 else None,
    }
    return feats


def funding_features(conn, symbol, entry):
    ms = int((entry - dt.timedelta(hours=8)).replace(tzinfo=dt.timezone.utc).timestamp() * 1000)
    rows = conn.execute(
        "SELECT funding_time_ms,rate FROM funding WHERE symbol=? AND funding_time_ms<? ORDER BY funding_time_ms",
        (symbol, ms)).fetchall()
    if not rows:
        return {}
    def total(days):
        cutoff = ms - days * DAY_MS
        return sum(float(r[1]) for r in rows if r[0] >= cutoff) * 100  # 转 %
    rates = [float(r[1]) for r in rows[-270:]]
    cur7 = [float(r[1]) for r in rows if r[0] >= ms - 7 * DAY_MS]
    pct = None
    if len(rates) >= 30 and cur7:
        pct = sum(1 for x in rates if x <= cur7[-1]) / len(rates) * 100
    return {
        "funding_7d_pct": total(7),
        "funding_30d_pct": total(30),
        "funding_last_pctile": pct,
        "funding_n": len(rows),
    }


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--intervals", default="/root/CryptoMonitor/backtest_interval_5m/intervals.csv")
    ap.add_argument("--out", default="/root/CryptoMonitor/backtest_interval_5m/features.csv")
    ap.add_argument("--cache", default="/root/CryptoMonitor/backtest_interval/klines_5m.sqlite3")
    ap.add_argument("--delay", type=float, default=0.12)
    ap.add_argument("--limit-symbols", type=int, default=0)
    args = ap.parse_args()

    segs_by_sym = load_segments("/root/CryptoMonitor/alerts.db")
    iv = list(csv.DictReader(open(args.intervals, encoding="utf-8-sig")))
    by_sym = defaultdict(list)
    for r in iv:
        by_sym[r["symbol"]].append(r)

    conn = cache_db(args.cache)
    fields = ["symbol", "entry_time", "entry_price", "wave", "prev_wave_gain", "prev_wave_len",
              "gap_prev_wave_h", "n7d", "n30d", "days_since_first", "signal_type", "hour",
              "run_up_7d", "run_up_30d", "dist_30d_high", "pos_30d_range", "days_since_30d_high",
              "vol_ratio_1d_7d", "funding_7d_pct", "funding_30d_pct", "funding_last_pctile", "funding_n",
              "liq", "net", "exit_reason"]
    out = open(args.out, "w", encoding="utf-8-sig", newline="")
    w = csv.DictWriter(out, fieldnames=fields)
    w.writeheader()

    syms = sorted(by_sym)
    if args.limit_symbols:
        syms = syms[: args.limit_symbols]
    t0 = time.time()
    done_syms = 0
    for si, sym in enumerate(syms, 1):
        try:
            fetch_1d(sym, conn, args.delay)
            fetch_funding(sym, conn, args.delay)
        except Exception as exc:  # noqa: BLE001
            print(f"[{si}/{len(syms)}] {sym} 数据失败: {exc}", flush=True)
            # 仍然输出，只是 kline/funding 字段为空
        segs = segs_by_sym.get(sym, [])
        for r in by_sym[sym]:
            entry = parse_local(r["entry_time"])
            entry_price = float(r["entry_price"])
            # alerts 上下文
            wi = None
            for i, seg in enumerate(segs):
                if seg[0][0] == entry:
                    wi = i
                    break
            wave = (wi + 1) if wi is not None else None
            prev_gain = prev_len = gap = None
            if wi is not None and wi > 0:
                prev = segs[wi - 1]
                prev_gain = (max(x[2] for x in prev) / prev[0][2] - 1) * 100
                prev_len = len(prev)
                gap = (entry - prev[-1][0]).total_seconds() / 3600
            n7 = n30 = None
            days_first = None
            if wi is not None:
                recs = [x for seg in segs for x in seg if x[0] <= entry]
                n7 = sum(1 for x in recs if (entry - x[0]).total_seconds() <= 7 * 86400)
                n30 = sum(1 for x in recs if (entry - x[0]).total_seconds() <= 30 * 86400)
                if recs:
                    days_first = (entry - recs[0][0]).total_seconds() / 86400
            kf = kline_features(conn, sym, entry, entry_price)
            ff = funding_features(conn, sym, entry)
            row = {
                "symbol": sym, "entry_time": r["entry_time"], "entry_price": r["entry_price"],
                "wave": wave, "prev_wave_gain": ("" if prev_gain is None else round(prev_gain, 4)),
                "prev_wave_len": prev_len, "gap_prev_wave_h": ("" if gap is None else round(gap, 4)),
                "n7d": n7, "n30d": n30, "days_since_first": ("" if days_first is None else round(days_first, 2)),
                "signal_type": r["signal_type"], "hour": entry.hour,
                "liq": r["exit_reason"].startswith("爆仓"), "net": r["net"], "exit_reason": r["exit_reason"],
            }
            for k, v in {**kf, **ff}.items():
                row[k] = "" if v is None else round(v, 6)
            w.writerow(row)
        out.flush()
        done_syms += 1
        if si % 20 == 0 or si == len(syms):
            print(f"[{si}/{len(syms)}] {sym} | {time.time()-t0:.0f}s", flush=True)
    out.close()
    conn.close()
    print(f"完成 {done_syms} 个币，耗时 {time.time()-t0:.0f}s -> {args.out}", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
