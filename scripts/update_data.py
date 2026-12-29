#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
市场短期情绪指标 —— 数据抓取与指标计算（零第三方依赖，仅标准库）

用法:
  python scripts/update_data.py --backfill     # 首次回补历史日线（约 5~10 分钟）
  python scripts/update_data.py                # 每个交易日收盘后运行：抓取最新快照 + 重算指标
  python scripts/update_data.py --rebuild      # 仅用本地库重算指标，不联网

数据流:
  新浪行情列表(全A快照: 代码/名称/收盘/成交额/总市值)  -> stocks 表 & 当日 bars
  腾讯前复权日K(历史: 日期/收盘/成交额)               -> bars 表(首次回补)
  腾讯指数日K(创业板指/中证红利/科创50)               -> index_bars 表（首次全量回抓 2012 起，之后每日只增量补最新 1 根；独立于股票库裁剪）
  bars + stocks + index_bars                        -> data/sentiment.js / data/sentiment.json

历史库滚动裁剪:
  每次运行后仅保留最近 KEEP_TRADING_DAYS(1100) 个交易日的日线（--keep-days 可调，0 关闭），
  早于裁剪点的 bars 会被删除，数据库文件体积稳定在上限不再增长。
"""
import argparse
import gzip
import json
import os
import sys
import sqlite3
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")
DB_PATH = os.path.join(DATA_DIR, "history.db")
LOG_PATH = os.path.join(DATA_DIR, "update.log")
UNIVERSE_PATH = os.path.join(DATA_DIR, "universe.json")

# 展示窗口（交易日数）：四张图统一显示最近 1000 个交易日
WIN_MARKET = 1000    # 全市场情绪 / 成交额集中度
WIN_MICRO = 1000     # 微盘情绪
WIN_MC = 1000        # 微盘温度计
KEEP_TRADING_DAYS = 1100  # 历史库滚动保留的交易日数（> 最长展示窗口 1000 + 20 日均线预热余量）
BACKFILL_START = "2022-06-01"

# 指数相对走势用到的指数（代码, 腾讯行情代码, 名称）
INDEX_SYMBOLS = (
    ("399006", "sz399006", "创业板指"),
    ("000922", "sh000922", "中证红利"),
    ("000688", "sh000688", "科创50"),
)
# 指数日线统一回抓到该日期起（创业板指/中证红利相对走势图固定从 2012-01-01 开始；
# 科创50 指数 2020 年才发布，库里自然只有 2020 年后的数据）
INDEX_START = "2012-01-01"
INDEX_MAX_PAGES = 12  # 指数全量回抓翻页上限（每页 640 根，约覆盖 20 年）
INDEX_INC_PAGES = 3   # 指数增量补抓翻页上限（约 1900 根，足够补齐长期缺口）
# 判定「库内已有完整历史」的起点：库内最早日期 <= 该值 + 20 天即视为完整，之后只做增量补抓。
# 创业板指 / 中证红利自 2012-01-01 起；科创50 指数 2020-01-02 才有数据。
INDEX_FULL_FROM = {
    "399006": "2012-01-01",
    "000922": "2012-01-01",
    "000688": "2020-01-01",
}
# 创业板指/中证红利相对走势图的参考警戒线（比值倍数）
CYB_RED_THRESHOLDS = (0.7, 0.3)

# 统一使用北京时间（GitHub Actions 运行环境为 UTC，避免页面/日志时间差 8 小时）
BJ_TZ = timezone(timedelta(hours=8))


def now_bj():
    return datetime.now(BJ_TZ)


def fmt_bj(dt=None):
    return (dt or now_bj()).strftime("%Y-%m-%d %H:%M:%S")


def log(msg):
    line = "[%s] %s" % (fmt_bj(), msg)
    print(line, flush=True)
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def http_get(url, timeout=20, retries=3, encoding=None):
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                "Referer": "https://finance.sina.com.cn/",
            })
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
            return body.decode(encoding, "ignore") if encoding else body
        except Exception as e:  # noqa
            last = e
            time.sleep(0.6 * (i + 1))
    raise last


# --------------------------------------------------------------------------
# SQLite
# --------------------------------------------------------------------------
def open_db():
    os.makedirs(DATA_DIR, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=OFF")
    con.executescript("""
        CREATE TABLE IF NOT EXISTS bars(
            code TEXT NOT NULL,
            date TEXT NOT NULL,
            close REAL NOT NULL,
            amount REAL NOT NULL,
            PRIMARY KEY (date, code)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS stocks(
            code TEXT PRIMARY KEY,
            symbol TEXT,
            name TEXT,
            shares REAL,          -- 总股本(亿股) = 最新总市值/最新收盘价，用于由前复权收盘价反推历史市值
            close_latest REAL,
            mcap_latest REAL,     -- 最新总市值(亿元)
            amount_latest REAL,   -- 最新成交额(元)
            updated TEXT
        );
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS index_bars(
            code TEXT NOT NULL,
            date TEXT NOT NULL,
            close REAL NOT NULL,
            PRIMARY KEY (date, code)
        ) WITHOUT ROWID;
    """)
    return con


def meta_get(con, k, default=None):
    row = con.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return row[0] if row else default


def meta_set(con, k, v):
    con.execute("INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)", (k, str(v)))


# --------------------------------------------------------------------------
# 1) 全 A 快照（新浪行情列表，分页）
# --------------------------------------------------------------------------
SINA_LIST = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
             "Market_Center.getHQNodeData?page={page}&num=100&sort=symbol&asc=1&node=hs_a&symbol=&_s_r_a=page")


def fetch_snapshot():
    rows, page = [], 1
    while True:
        arr = None
        for attempt in range(4):
            try:
                arr = json.loads(http_get(SINA_LIST.format(page=page), timeout=25))
                break
            except Exception:
                time.sleep(0.8)
        if arr is None:
            raise RuntimeError("新浪行情列表第 %d 页获取失败" % page)
        if not arr:
            break
        rows += arr
        page += 1
        if len(arr) < 100:
            break
    seen, out = set(), []
    for r in rows:
        sym, code, name = r.get("symbol"), r.get("code"), r.get("name")
        if not sym or not code or sym in seen:
            continue
        seen.add(sym)
        try:
            close = float(r["trade"]) if r.get("trade") else 0.0
            amount = float(r["amount"]) if r.get("amount") else 0.0
            mktcap = float(r["mktcap"]) / 10000.0 if r.get("mktcap") else 0.0  # 万元 -> 亿元
        except Exception:
            continue
        if close <= 0 or mktcap <= 0:
            continue
        out.append({"symbol": sym, "code": code, "name": name, "close": close,
                    "amount": amount, "mktcap": mktcap})
    return out


def save_universe(snap):
    tmp = UNIVERSE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(snap, f, ensure_ascii=False)
    os.replace(tmp, UNIVERSE_PATH)


def update_stocks_and_today(con, snap, trade_date):
    """把快照写入 stocks 表，并覆盖写入 trade_date 当日的 bars。

    仅保留沪深 A 股（sh/sz），剔除北交所与无效标的，保证全市场口径的口径一致。
    """
    now = fmt_bj()
    stock_rows, bar_rows, dropped = [], [], []
    for x in snap:
        sym = x["symbol"]
        if sym[:2] not in ("sh", "sz"):
            dropped.append(x["code"])
            continue
        shares = x["mktcap"] / x["close"]
        stock_rows.append((x["code"], sym, x["name"], shares, x["close"],
                           x["mktcap"], x["amount"], now))
        bar_rows.append((x["code"], trade_date, x["close"], x["amount"]))
    with con:
        con.executemany(
            "INSERT OR REPLACE INTO stocks(code,symbol,name,shares,close_latest,mcap_latest,amount_latest,updated)"
            " VALUES(?,?,?,?,?,?,?,?)", stock_rows)
        con.executemany("INSERT OR REPLACE INTO bars(code,date,close,amount) VALUES(?,?,?,?)", bar_rows)
        # 清理历史版本可能混入的非沪深标的
        if dropped:
            con.executemany("DELETE FROM bars WHERE code=?", [(c,) for c in dropped])
            con.executemany("DELETE FROM stocks WHERE code=?", [(c,) for c in dropped])
    return len(stock_rows)


# --------------------------------------------------------------------------
# 2) 腾讯前复权日K（历史回补，每页 640 根）
# --------------------------------------------------------------------------
TX_KLINE = ("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
            "?param={sym},day,{start},{end},640,qfq")


def fetch_kline_page(sym, end_date, start=BACKFILL_START):
    txt = http_get(TX_KLINE.format(sym=sym, start=start, end=end_date), timeout=20)
    d = json.loads(txt)
    node = (d.get("data") or {}).get(sym) or {}
    bars = node.get("qfqday") or node.get("day") or []
    out = []
    for b in bars:
        try:
            date, close = b[0], float(b[2])
            amount = float(b[8]) * 10000.0 if len(b) > 8 and b[8] not in ("", None) else 0.0  # 万元 -> 元
        except Exception:
            continue
        if date >= start and close > 0:
            out.append((date, close, amount))
    return out


def fetch_stock_history(sym, start=BACKFILL_START, max_pages=4):
    """抓取标的 [start, 最新] 的全部日K，自动翻页（股票默认自 BACKFILL_START，指数自 INDEX_START）。"""
    end = now_bj().strftime("%Y-%m-%d")
    res = []
    for _ in range(max_pages):
        try:
            page = fetch_kline_page(sym, end, start=start)
        except Exception:
            page = []
        if not page:
            break
        res = page + res
        if len(page) < 640 or page[0][0] <= start:
            break
        # 继续抓取上一页：结束日期取本页首个交易日的前一天
        end = _prev_day(page[0][0])
    # 去重 & 排序
    seen, clean = set(), []
    for d, c, a in sorted(res, key=lambda t: t[0]):
        if d in seen:
            continue
        seen.add(d)
        clean.append((d, c, a))
    return clean


def _prev_day(date_str):
    return (datetime.strptime(date_str, "%Y-%m-%d").date() - timedelta(days=1)).strftime("%Y-%m-%d")


def _add_days(date_str, days):
    return (datetime.strptime(date_str, "%Y-%m-%d").date() + timedelta(days=days)).strftime("%Y-%m-%d")


def update_indices(con):
    """指数日线更新（写入 index_bars；失败则沿用库内旧数据）。

    增量优先：库内已有完整历史（最早日期 <= INDEX_FULL_FROM + 20 天）时，
    只从库内最后一个交易日开始抓取（1 次请求，重叠最后 1 天做覆盖修正），
    每个交易日实际只新增当天 1 根 K 线；只有首次运行或历史缺失时才全量回抓。
    """
    total = 0
    for code, sym, name in INDEX_SYMBOLS:
        first_d, last_d, cnt = con.execute(
            "SELECT MIN(date), MAX(date), COUNT(*) FROM index_bars WHERE code=?", (code,)).fetchone()
        full_from = INDEX_FULL_FROM.get(code, INDEX_START)
        has_full = bool(first_d) and first_d <= _add_days(full_from, 20)
        if has_full:
            mode, start, pages = "增量", last_d, INDEX_INC_PAGES
        else:
            mode, start, pages = "全量", full_from, INDEX_MAX_PAGES
        try:
            bars = fetch_stock_history(sym, start=start, max_pages=pages)
        except Exception as e:
            log("指数 %s(%s)[%s] 抓取失败，沿用库内 %d 根: %r" % (name, sym, mode, cnt, e))
            continue
        if not bars:
            log("指数 %s(%s)[%s] 未获取到新数据，沿用库内 %d 根" % (name, sym, mode, cnt))
            continue
        rows = [(code, d, c) for d, c, _ in bars if d >= full_from]
        with con:
            con.executemany("INSERT OR REPLACE INTO index_bars(code,date,close) VALUES(?,?,?)", rows)
        total += len(rows)
        after = con.execute("SELECT COUNT(*) FROM index_bars WHERE code=?", (code,)).fetchone()[0]
        log("指数 %s(%s)[%s]：抓取 %d 根（%s ~ %s），库内合计 %d 根，最新 %s 收 %.2f" % (
            name, sym, mode, len(rows), rows[0][1] if rows else "-", rows[-1][1] if rows else "-",
            after, bars[-1][0], bars[-1][1]))
    return total


def cmd_backfill(con, limit=None, workers=12):
    snap = fetch_snapshot()
    save_universe(snap)
    trade_date = latest_trade_date()
    n = update_stocks_and_today(con, snap, trade_date)
    log("快照 %d 只（%s），已写入 stocks / 当日 bars" % (n, trade_date))

    targets = [x for x in snap if x["symbol"][:2] in ("sh", "sz")]  # 北交所不参与
    if limit:
        targets = targets[:limit]
    log("开始回补日K：%d 只，线程 %d" % (len(targets), workers))

    con.execute("DELETE FROM bars WHERE date < ?", (trade_date,))
    con.commit()
    done, failed, bars_total = 0, [], 0
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(fetch_stock_history, x["symbol"]): x for x in targets}
        buf = []
        for fut in as_completed(futs):
            x = futs[fut]
            try:
                bars = fut.result()
            except Exception as e:
                failed.append((x["symbol"], repr(e)[:60]))
                bars = []
            rows = [(x["code"], d, c, a) for d, c, a in bars if d < trade_date]
            buf += rows
            bars_total += len(rows)
            done += 1
            if len(buf) >= 40000:
                with con:
                    con.executemany("INSERT OR REPLACE INTO bars(code,date,close,amount) VALUES(?,?,?,?)", buf)
                buf = []
            if done % 300 == 0 or done == len(targets):
                log("回补进度 %d/%d，K线 %d 根，失败 %d，用时 %.0fs" %
                    (done, len(targets), bars_total, len(failed), time.time() - t0))
        if buf:
            with con:
                con.executemany("INSERT OR REPLACE INTO bars(code,date,close,amount) VALUES(?,?,?,?)", buf)
    meta_set(con, "backfilled_at", fmt_bj())
    con.commit()
    log("历史回补完成：K线 %d 根，失败 %d 只 %s" % (bars_total, len(failed), failed[:5]))
    update_indices(con)


def latest_trade_date():
    """用上证指数最新日K确定最新交易日。"""
    try:
        txt = http_get(TX_KLINE.format(sym="sh000001", start="2026-01-01", end=now_bj().strftime("%Y-%m-%d")),
                       timeout=15)
        d = json.loads(txt)
        node = d["data"]["sh000001"]
        bars = node.get("qfqday") or node.get("day") or []
        if bars:
            return bars[-1][0]
    except Exception as e:
        log("获取最新交易日失败: %r" % e)
    # 兜底：用腾讯实时行情时间戳
    try:
        txt = http_get("https://qt.gtimg.cn/q=sh000001", timeout=10, encoding="gbk")
        parts = txt.split("~")
        ts = parts[30]  # yyyymmddHHMMSS
        return "%s-%s-%s" % (ts[:4], ts[4:6], ts[6:8])
    except Exception:
        return now_bj().strftime("%Y-%m-%d")


def prune_bars(con, keep=KEEP_TRADING_DAYS):
    """滚动裁剪：只保留最近 keep 个交易日的日线，避免历史库无限增长。

    保留量 >= WIN_MC(1000) + 100 个交易日预热余量，页面全部序列与分位口径不受影响。
    删除后 SQLite 释放的页会被后续插入复用，文件体积稳定在上限不再增长。
    """
    if not keep or keep <= 0:
        return 0
    rows = con.execute("SELECT DISTINCT date FROM bars ORDER BY date DESC LIMIT ?", (keep,)).fetchall()
    if len(rows) < keep:
        log("滚动裁剪：当前仅 %d 个交易日（不足 %d），无需裁剪" % (len(rows), keep))
        return 0
    cutoff = rows[-1][0]
    n, nd = con.execute("SELECT COUNT(*), COUNT(DISTINCT date) FROM bars WHERE date < ?", (cutoff,)).fetchone()
    if not n:
        log("滚动裁剪：保留最近 %d 个交易日（自 %s 起），无更早数据" % (keep, cutoff))
        return 0
    with con:
        con.execute("DELETE FROM bars WHERE date < ?", (cutoff,))
        # 指数日线只保留 INDEX_START 之后的部分，不受股票日线的滚动裁剪影响
        con.execute("DELETE FROM index_bars WHERE date < ?", (INDEX_START,))
        meta_set(con, "pruned_before", cutoff)
    log("滚动裁剪：保留最近 %d 个交易日（自 %s 起），删除 %d 个交易日 / %d 行" % (keep, cutoff, nd, n))
    return n


def cmd_daily(con, workers=12):
    snap = fetch_snapshot()
    save_universe(snap)
    trade_date = latest_trade_date()
    n = update_stocks_and_today(con, snap, trade_date)
    log("每日更新：%s 快照 %d 只写入完成" % (trade_date, n))
    update_indices(con)
    # 对最新交易日仍缺失的股票（停牌/新股）无需处理；历史缺口只在首次回补时抓取
    return trade_date


# --------------------------------------------------------------------------
# 3) 指标计算
# --------------------------------------------------------------------------
def ma_flags(codes, dates_idx, closes, n=20):
    """对每只股票的收盘序列计算是否站上 n 日均线。closes: code -> list[float|None]（按全局日期对齐）"""
    flags = {}
    for code in codes:
        arr = closes[code]
        out = [None] * len(arr)  # None=无法计算, True/False
        s, cnt = 0.0, 0
        q = []
        for i, v in enumerate(arr):
            if v is None:
                continue  # 停牌/未上市：不参与，窗口保持最近 n 个有效交易日
            q.append(v)
            s += v
            if len(q) > n:
                s -= q.pop(0)
            if len(q) == n:
                out[i] = v > s / n
        flags[code] = out
    return flags


def is_excluded_micro(code, name):
    """微盘股池剔除：ST/退市、科创板(688/689)、北交所；仅保留沪深主板+创业板。"""
    if name and ("ST" in name.upper() or "退" in name):
        return True
    if code.startswith("688") or code.startswith("689"):
        return True
    if code[:1] in ("4", "8", "9"):
        return True
    return False


def compute(con):
    log("开始计算指标 ...")
    # ---- 读 stocks ----
    stocks = {}
    for code, name, shares in con.execute("SELECT code,name,shares FROM stocks"):
        stocks[code] = {"name": name or "", "shares": shares or 0.0}

    # ---- 读 bars ----
    cur = con.execute("SELECT date, code, close, amount FROM bars ORDER BY date, code")
    raw = {}
    all_dates = set()
    for date, code, close, amount in cur:
        if code not in stocks:
            continue
        d = raw.get(date)
        if d is None:
            d = raw[date] = ({}, {})
        d[0][code] = close
        d[1][code] = amount
        all_dates.add(date)
    dates = sorted(all_dates)
    if not dates:
        raise RuntimeError("bars 表为空，请先 --backfill")
    log("读取完成：%d 个交易日 × 约 %d 只股票" % (len(dates), len(stocks)))

    # ---- 组装全局对齐的收盘/成交额矩阵 ----
    codes = sorted(stocks.keys())
    closes = {c: [None] * len(dates) for c in codes}
    amounts = {c: [0.0] * len(dates) for c in codes}
    mcap_rows = {}  # date_index -> list[(code, mcap)]
    for i, date in enumerate(dates):
        cl, am = raw[date]
        ml = []
        for code, close in cl.items():
            closes[code][i] = close
            amounts[code][i] = am.get(code, 0.0)
            shares = stocks[code]["shares"]
            if shares > 0:
                ml.append((code, shares * close))
        mcap_rows[i] = ml
        raw[date] = None
    del raw

    flags = ma_flags(codes, dates, closes, 20)

    # ---- 逐日指标 ----
    ma20_series, top5_series, mc_series, micro_series = [], [], [], []
    for i in range(len(dates)):
        cl = [c for c in codes if closes[c][i] is not None]
        # 全市场站上20日均线比例（仅统计可计算MA20的个股）
        valid = [c for c in cl if flags[c][i] is not None]
        up = sum(1 for c in valid if flags[c][i])
        ma20 = round(up / len(valid) * 100, 2) if valid else None
        ma20_series.append(ma20)

        # Top5% 成交额占比（仅统计当日有成交额的个股）
        amts = sorted((amounts[c][i] for c in cl if amounts[c][i] > 0), reverse=True)
        tot = sum(amts)
        if tot > 0:
            k = max(1, int(len(amts) * 0.05 + 1e-9))
            if k < len(amts):
                top5 = round(sum(amts[:k]) / tot * 100, 2)
            else:
                top5 = round(tot / tot * 100, 2)
        else:
            top5 = None
        top5_series.append(top5)

        # 微盘股池：剔除 ST/退市/科创/北交 后总市值最小的 100 只
        pool = [(mcap, c) for c, mcap in mcap_rows[i] if mcap > 0 and not is_excluded_micro(c, stocks[c]["name"])]
        pool.sort()
        top = pool[:100]
        if len(top) == 100:
            vals = sorted(x[0] for x in top)
            median = (vals[49] + vals[50]) / 2.0
            mc_series.append(round(median, 2))
            cnt_valid = 0
            cnt_up = 0
            for _, c in top:
                f = flags[c][i]
                if f is None:
                    continue
                cnt_valid += 1
                if f:
                    cnt_up += 1
            micro_series.append(round(cnt_up / cnt_valid * 100, 1) if cnt_valid else None)
        else:
            mc_series.append(None)
            micro_series.append(None)

    # ---- 组装输出（截取展示窗口）----
    def tail(arr, n):
        return arr[-n:] if len(arr) > n else arr[:]

    idx_mkt = max(0, len(dates) - WIN_MARKET)
    idx_mic = max(0, len(dates) - WIN_MICRO)
    idx_mc = max(0, len(dates) - WIN_MC)

    d_mkt = dates[idx_mkt:]
    ma20_w, top5_w = tail(ma20_series, WIN_MARKET), tail(top5_series, WIN_MARKET)
    # 全市场两项序列首日可能不足 20 日均线窗口，去掉开头 None
    while ma20_w and ma20_w[0] is None:
        ma20_w.pop(0)
        top5_w.pop(0)
        d_mkt = d_mkt[1:]

    # ---- 指数相对走势 ----
    # 创业板指/中证红利：固定自 INDEX_START(2012-01-01) 起至最新交易日（指数日线单独保留，不受股票库裁剪影响）
    # 科创50/中证红利：与 d_mkt 同一交易日窗口（近 1000 个交易日）
    idx_close = {}
    for code, d, c in con.execute("SELECT code, date, close FROM index_bars"):
        idx_close.setdefault(code, {})[d] = c

    def ratio_series(num_code, den_code, day_list):
        ds, vs = [], []
        for d in day_list:
            a = idx_close.get(num_code, {}).get(d)
            b = idx_close.get(den_code, {}).get(d)
            if a and b:
                ds.append(d)
                vs.append(round(a / b, 4))
        return ds, vs

    idx_days = sorted(d for d in set(idx_close.get("399006", {})) & set(idx_close.get("000922", {}))
                      if d >= INDEX_START)
    cyb_dates, cyb_vals = ratio_series("399006", "000922", idx_days)
    kc_dates, kc_vals = ratio_series("000688", "000922", d_mkt)
    if not cyb_dates or not kc_dates:
        log("提示：指数日线不足，相对走势图序列为空（%d / %d 点）" % (len(cyb_dates), len(kc_dates)))
    else:
        log("相对走势：创业板指/中证红利 %d 点（%s 起），科创50/中证红利 %d 点（%s 起）" % (
            len(cyb_dates), cyb_dates[0], len(kc_dates), kc_dates[0]))

    d_mc, mc_w = dates[idx_mc:], tail(mc_series, WIN_MC)
    d_mic, micro_w = dates[idx_mic:], tail(micro_series, WIN_MICRO)
    while d_mic and micro_w and micro_w[0] is None:
        micro_w.pop(0)
        d_mic = d_mic[1:]

    def clean(x):
        return [None if v is None else v for v in x]

    top5_valid = [v for v in top5_w if v is not None]
    mc_valid = [v for v in mc_w if v is not None]
    out = {
        "generated_at": fmt_bj(),
        "updated_date": dates[-1],
        "dates": d_mkt,
        "ma20": clean(ma20_w),
        "top5": clean(top5_w),
        "mean5": round(sum(top5_valid) / len(top5_valid), 2) if top5_valid else None,
        "y2min": round(min(top5_valid) * 0.96, 2) if top5_valid else None,
        "y2max": round(max(top5_valid) * 1.04, 2) if top5_valid else None,
        "last_ma20": ma20_series[-1],
        "last_top5": top5_series[-1],
        "mc_dates": d_mc,
        "mc_vals": clean(mc_w),
        "mc_last": mc_series[-1],
        "mc_mean": round(sum(mc_valid) / len(mc_valid), 2) if mc_valid else None,
        "mc_ymin": round(min(mc_valid) * 0.9, 1) if mc_valid else None,
        "mc_ymax": round(max(mc_valid) * 1.1, 1) if mc_valid else None,
        "micro_dates": d_mic,
        "micro_vals": clean(micro_w),
        "micro_last": micro_series[-1],
        "cyb_red_dates": cyb_dates,
        "cyb_red_vals": cyb_vals,
        "cyb_red_last": cyb_vals[-1] if cyb_vals else None,
        "cyb_red_lines": list(CYB_RED_THRESHOLDS),
        "kc_red_dates": kc_dates,
        "kc_red_vals": kc_vals,
        "kc_red_last": kc_vals[-1] if kc_vals else None,
    }
    # 供前端展示的区间信息
    out["stats"] = {
        "trading_days": len(dates),
        "universe": len(codes),
        "market_start": d_mkt[0] if d_mkt else None,
        "micro_start": d_mic[0] if d_mic else None,
        "mc_start": d_mc[0] if d_mc else None,
        "ma20_pct": None,
        "mc_pct": None,
    }
    if ma20_series and ma20_series[-1] is not None:
        hist = [v for v in ma20_series if v is not None]
        out["stats"]["ma20_pct"] = round(sum(1 for v in hist if v <= ma20_series[-1]) / len(hist) * 100, 1)
    if micro_series and micro_series[-1] is not None:
        hist = [v for v in micro_series if v is not None]
        out["stats"]["micro_pct"] = round(sum(1 for v in hist if v <= micro_series[-1]) / len(hist) * 100, 1)
    if mc_series and mc_series[-1] is not None:
        hist = [v for v in mc_series if v is not None]
        out["stats"]["mc_pct"] = round(sum(1 for v in hist if v <= mc_series[-1]) / len(hist) * 100, 1)
    if top5_series and top5_series[-1] is not None:
        hist = [v for v in top5_series if v is not None]
        out["stats"]["top5_pct"] = round(sum(1 for v in hist if v <= top5_series[-1]) / len(hist) * 100, 1)

    write_outputs(out)
    return out


def write_outputs(out):
    os.makedirs(DATA_DIR, exist_ok=True)
    js = json.dumps(out, ensure_ascii=False, separators=(",", ":"))
    for path, content in [
        (os.path.join(DATA_DIR, "sentiment.json"), js),
        (os.path.join(DATA_DIR, "sentiment.js"), "window.SENT_DATA = " + js + ";\n"),
    ]:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp, path)
    log("指标已输出：截至 %s | 全部均线比例 %s%% | Top5%%占比 %s%% | 微盘市值中位数 %s亿 | 微盘均线比例 %s%%" % (
        out["updated_date"], out["last_ma20"], out["last_top5"], out["mc_last"], out["micro_last"]))


# --------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--backfill", action="store_true", help="首次回补历史日K")
    ap.add_argument("--rebuild", action="store_true", help="只用本地库重算指标")
    ap.add_argument("--limit", type=int, default=None, help=argparse.SUPPRESS)
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--keep-days", type=int, default=KEEP_TRADING_DAYS,
                    help="历史库滚动保留的交易日数，0 表示不裁剪（默认 %d）" % KEEP_TRADING_DAYS)
    args = ap.parse_args()

    con = open_db()
    try:
        if args.backfill:
            cmd_backfill(con, limit=args.limit, workers=args.workers)
        elif not args.rebuild:
            cmd_daily(con, workers=args.workers)
        prune_bars(con, keep=args.keep_days)
        compute(con)
    finally:
        con.close()


if __name__ == "__main__":
    main()
