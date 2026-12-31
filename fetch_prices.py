"""Nightly daily bars for every liquid US stock. Output goes to the data branch."""
import datetime as dt
import json
import os
import re
import sys
import time
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import yfinance as yf

OUT = "out"
MIN_PRICE = 1.0        # last close, dollars
MIN_DOLLAR_VOL = 1e6   # 50-day average dollar volume
MIN_FRESH = 2000       # publish nothing if fewer names have the latest bar
BATCH = 100
INDEXES = ["^GSPC", "^NDX", "^VIX", "SPY", "QQQ", "IWM", "RSP", "HYG", "TLT"]
UA = {"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}
SKIP = re.compile(r"\b(warrants?|rights?|preferred|notes?|debentures?|etns?)\b", re.I)
COLS = ["date", "symbol", "open", "high", "low", "close", "volume"]


def universe():
    """Symbol, name, sector, industry, market cap. Falls back to exchange lists."""
    try:
        r = requests.get("https://api.nasdaq.com/api/screener/stocks?tableonly=true&download=true",
                         headers=UA, timeout=60)
        r.raise_for_status()
        u = pd.DataFrame(r.json()["data"]["rows"])
        u["last"] = pd.to_numeric(u["lastsale"].str.replace(r"[$,]", "", regex=True), errors="coerce")
        u = u[u["last"].isna() | (u["last"] >= MIN_PRICE)]
        u = u.rename(columns={"marketCap": "market_cap"})
    except Exception as e:
        print("screener failed, using exchange lists:", e)
        base = "https://www.nasdaqtrader.com/dynamic/SymDir/"
        a = pd.read_csv(base + "nasdaqlisted.txt", sep="|").rename(columns={"Symbol": "symbol"})
        b = pd.read_csv(base + "otherlisted.txt", sep="|").rename(columns={"ACT Symbol": "symbol"})
        u = pd.concat([a, b]).rename(columns={"Security Name": "name"})
        u = u[(u["ETF"] == "N") & (u["Test Issue"] == "N")]
    u = u.reindex(columns=["symbol", "name", "sector", "industry", "market_cap"])
    u["symbol"] = u["symbol"].astype(str).str.strip()
    u = u[~u["symbol"].str.contains(r"[\^$]") & ~u["name"].fillna("").str.contains(SKIP)]
    u["symbol"] = u["symbol"].str.replace(r"[./]", "-", regex=True)
    return u.drop_duplicates("symbol").sort_values("symbol")


def pull(symbols, period):
    """Long table of split-adjusted bars. Missing names get two more tries."""
    got, todo = {}, list(symbols)
    for attempt in range(3):
        for i in range(0, len(todo), BATCH):
            chunk = todo[i:i + BATCH]
            try:
                d = yf.download(chunk, period=period, interval="1d", group_by="ticker",
                                auto_adjust=False, actions=False, threads=8, progress=False)
            except Exception as e:
                print("batch failed:", e)
                time.sleep(20)
                continue
            for s in set(d.columns.get_level_values(0)) & set(chunk):
                x = d[s].dropna(subset=["Close"])
                if len(x):
                    got[s] = x
            time.sleep(1)
        todo = [s for s in todo if s not in got]
        print(f"pass {attempt + 1}: {len(got)} names, {len(todo)} missing", flush=True)
        if not todo:
            break
        time.sleep(30)
    rows = []
    for s, x in got.items():
        x = x[["Open", "High", "Low", "Close", "Volume"]].copy()
        x.columns = COLS[2:]
        x.insert(0, "symbol", s)
        x.insert(0, "date", pd.to_datetime(x.index).strftime("%Y-%m-%d"))
        rows.append(x)
    if not rows:
        sys.exit("no prices came back")
    t = pd.concat(rows, ignore_index=True)
    t[["open", "high", "low", "close"]] = t[["open", "high", "low", "close"]].round(4)
    t["volume"] = t["volume"].fillna(0).astype("int64")
    return t.sort_values(["symbol", "date"], ignore_index=True)


def main():
    now = dt.datetime.now(ZoneInfo("America/New_York"))
    if (os.environ.get("GITHUB_EVENT_NAME") == "schedule" and now.weekday() < 5
            and 4 <= now.hour < 16):
        print("before the close, skipping")
        return
    os.makedirs(OUT, exist_ok=True)
    idx = pull(INDEXES, "2y")
    latest = idx.loc[idx["symbol"] == "SPY", "date"].max()
    u = universe()
    print(len(u), "symbols to pull, latest session", latest, flush=True)
    p = pull(u["symbol"], "18mo")
    p = p[p["date"] <= latest]
    tail = p.groupby("symbol").tail(50)
    dv = (tail["close"] * tail["volume"]).groupby(tail["symbol"]).mean()
    last = p.groupby("symbol").tail(1).set_index("symbol")
    keep = last.index[(last["close"] >= MIN_PRICE) & (dv.reindex(last.index) >= MIN_DOLLAR_VOL)]
    fresh = int((last.loc[keep, "date"] == latest).sum())
    print(len(keep), "kept,", fresh, "current")
    if fresh < MIN_FRESH:
        sys.exit(f"only {fresh} names current, keeping last night's files")
    p = p[p["symbol"].isin(keep)]
    u = u[u["symbol"].isin(keep)].copy()
    u["last_date"] = u["symbol"].map(last["date"])
    u["avg_dollar_vol_50d"] = u["symbol"].map(dv).round(0)
    p.to_csv(f"{OUT}/us_ohlc.csv.gz", index=False)
    p[p["date"] >= sorted(p["date"].unique())[-10:][0]].to_csv(f"{OUT}/us_ohlc_10d.csv", index=False)
    idx.to_csv(f"{OUT}/index_ohlc.csv", index=False)
    u.to_csv(f"{OUT}/universe.csv", index=False)
    status = {"latest_session": latest, "names": len(keep), "names_current": fresh,
              "built_et": now.strftime("%Y-%m-%d %H:%M")}
    with open(f"{OUT}/status.json", "w") as f:
        json.dump(status, f, indent=1)
    print(status)


if __name__ == "__main__":
    main()
