"""Nightly daily bars for every liquid US stock. Output goes to the data branch."""
import datetime as dt
import json
import os
import re
import sys
import time
from zoneinfo import ZoneInfo

import pandas as pd
import yfinance as yf
from yfinance.const import EQUITY_SCREENER_EQ_MAP
from yfinance.data import YfData

OUT = "out"
MIN_PRICE = 1.0        # last close, dollars
MIN_DOLLAR_VOL = 1e6   # 50-day average dollar volume
MIN_FRESH = 2000       # publish nothing if fewer names have the latest bar
BATCH = 100
INDEXES = ["^GSPC", "^NDX", "^VIX", "SPY", "QQQ", "IWM", "RSP", "HYG", "TLT"]
SKIP = re.compile(r"\b(?:warrants?|rights?|preferred|notes?|debentures?|etns?)\b", re.I)
COLS = ["date", "symbol", "open", "high", "low", "close", "volume"]


def universe():
    """Every listed US stock from the exchange symbol lists."""
    base = "https://www.nasdaqtrader.com/dynamic/SymDir/"
    a = pd.read_csv(base + "nasdaqlisted.txt", sep="|", keep_default_na=False)
    b = pd.read_csv(base + "otherlisted.txt", sep="|", keep_default_na=False)
    u = pd.concat([a.rename(columns={"Symbol": "symbol"}), b.rename(columns={"ACT Symbol": "symbol"})])
    u = u.rename(columns={"Security Name": "name"})
    u = u[(u["ETF"] == "N") & (u["Test Issue"] == "N")][["symbol", "name"]]
    u = u[~u["symbol"].str.contains(r"[\^$]") & ~u["name"].str.contains(SKIP)]
    u["symbol"] = u["symbol"].str.strip().str.replace(r"[./]", "-", regex=True)
    return u.drop_duplicates("symbol").sort_values("symbol")


def industries():
    """Yahoo sector, industry and live quote for every US stock, one industry at a time."""
    tags, quotes = [], {}
    todo = [(s, i) for s, names in EQUITY_SCREENER_EQ_MAP["industry"].items() for i in sorted(names)]
    for attempt in range(4):
        redo = []
        for sector, ind in todo:
            q = yf.EquityQuery("and", [yf.EquityQuery("eq", ["region", "us"]),
                                       yf.EquityQuery("eq", ["industry", ind])])
            off, total = 0, 1
            while off < total:
                try:
                    r = yf.screen(q, offset=off, size=250, sortField="ticker", sortAsc=True)
                except Exception as e:
                    print("will retry", ind, "-", e, flush=True)
                    redo.append((sector, ind))
                    time.sleep(15)
                    break
                total = r.get("total", 0)
                for x in r.get("quotes", []):
                    quotes[x["symbol"]] = x
                    tags.append((x["symbol"], sector, ind, x.get("marketCap")))
                off += 250
                time.sleep(0.2)
        todo = redo
        if not todo:
            break
        time.sleep(30)
    print(len(quotes), "names tagged, industries skipped:", [i for _, i in todo], flush=True)
    t = pd.DataFrame(tags, columns=["symbol", "sector", "industry", "market_cap"])
    return t.drop_duplicates("symbol"), quotes


def add_today(t, latest, quotes):
    """Yahoo's daily history can lag after the close. Fill the last bar from live quotes."""
    last = t.groupby("symbol")["date"].max()
    stale = list(last.index[last < latest])
    need = [s for s in stale if s not in quotes]
    for i in range(0, len(need), BATCH):
        try:
            r = YfData().get_raw_json("https://query1.finance.yahoo.com/v7/finance/quote",
                                      params={"symbols": ",".join(need[i:i + BATCH]), "formatted": "false"})
            quotes.update({x["symbol"]: x for x in r["quoteResponse"]["result"]})
        except Exception as e:
            print("quote batch failed:", e)
        time.sleep(0.5)
    rows = []
    for s in stale:
        x = quotes.get(s, {})
        v = [x.get("regularMarket" + k) for k in ("Open", "DayHigh", "DayLow", "Price", "Volume")]
        if x.get("regularMarketTime") and all(v[:4]):
            day = dt.datetime.fromtimestamp(x["regularMarketTime"], ZoneInfo("America/New_York"))
            if day.strftime("%Y-%m-%d") == latest:
                rows.append([latest, s] + [round(float(k), 4) for k in v[:4]] + [int(v[4] or 0)])
    print(len(stale), "names lacked the", latest, "bar,", len(rows), "filled from quotes", flush=True)
    if rows:
        t = pd.concat([t, pd.DataFrame(rows, columns=COLS)], ignore_index=True)
    return t.sort_values(["symbol", "date"], ignore_index=True)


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
    latest = idx.loc[idx["symbol"] == "^GSPC", "date"].max()
    idx = add_today(idx, latest, {})
    u = universe()
    print(len(u), "symbols to pull, latest session", latest, flush=True)
    tags, quotes = industries()
    p = pull(u["symbol"], "18mo")
    p = add_today(p[p["date"] <= latest], latest, quotes)
    tail = p.groupby("symbol").tail(50)
    dv = (tail["close"] * tail["volume"]).groupby(tail["symbol"]).mean()
    last = p.groupby("symbol").tail(1).set_index("symbol")
    keep = last.index[(last["close"] >= MIN_PRICE) & (dv.reindex(last.index) >= MIN_DOLLAR_VOL)]
    fresh = int((last.loc[keep, "date"] == latest).sum())
    print(len(keep), "kept,", fresh, "current")
    if fresh < MIN_FRESH:
        sys.exit(f"only {fresh} names current, keeping last night's files")
    p = p[p["symbol"].isin(keep)]
    u = u[u["symbol"].isin(keep)].merge(tags, on="symbol", how="left")
    try:  # keep last night's labels for anything Yahoo skipped tonight
        old = pd.read_csv(f"https://raw.githubusercontent.com/{os.environ['GITHUB_REPOSITORY']}/data/universe.csv",
                          keep_default_na=False, na_values=[""]).set_index("symbol")
        for c in ("sector", "industry"):
            u[c] = u[c].fillna(u["symbol"].map(old[c]))
    except Exception as e:
        print("no earlier labels:", e)
    u["last_date"] = u["symbol"].map(last["date"])
    u["avg_dollar_vol_50d"] = u["symbol"].map(dv).round(0)
    p.to_csv(f"{OUT}/us_ohlc.csv.gz", index=False)
    p[p["date"] >= sorted(p["date"].unique())[-10:][0]].to_csv(f"{OUT}/us_ohlc_10d.csv", index=False)
    idx.to_csv(f"{OUT}/index_ohlc.csv", index=False)
    u.to_csv(f"{OUT}/universe.csv", index=False)
    status = {"latest_session": latest, "names": len(keep), "names_current": fresh,
              "names_with_industry": int(u["industry"].notna().sum()),
              "built_et": now.strftime("%Y-%m-%d %H:%M")}
    with open(f"{OUT}/status.json", "w") as f:
        json.dump(status, f, indent=1)
    print(status)


if __name__ == "__main__":
    main()
