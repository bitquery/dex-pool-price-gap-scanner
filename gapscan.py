#!/usr/bin/env python3
"""Price-gap scanner across DEX pools on Base, built on the Bitquery API.

Finds token pairs that trade in two or more pools at prices further apart
than the two pool fees. Data and signals only: there is no order code here.

  python3 gapscan.py pair TOKEN_A TOKEN_B     every pool of one pair, right now
  python3 gapscan.py live --minutes 10        live table of gaps from the stream
  python3 gapscan.py replay --since 2026-12-17T00:00:00Z --till 2026-12-18T00:00:00Z
  python3 gapscan.py stats gaps.csv           gaps per hour and median time open

Set BITQUERY_TOKEN first. The live command needs a plan with streams.
"""
import argparse
import asyncio
import csv
import datetime as dt
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request

API = "https://streaming.bitquery.io/graphql"
WSS = "wss://streaming.bitquery.io/graphql"
MIN_FEE, MAX_FEE = 0.00001, 0.2       # pool fee as a fraction: 0.001% to 20%

# One row per pool event and per price level. Level 0 is the pool's spot
# price. Level 10 is the size that fits inside the first step of the table.
FIELDS = """
      Block { Number Time }
      Transaction { Index }
      Log { Index }
      Price {
        SlippageBasisPoints
        AtoB { Price MaxAmountIn MinAmountOut MaxAmountInInUSD }
        BtoA { Price MaxAmountIn MinAmountOut MaxAmountInInUSD }
        Pool {
          SmartContract
          PoolId
          CurrencyA { SmartContract Symbol }
          CurrencyB { SmartContract Symbol }
        }
        Dex { ProtocolName }
      }"""

HISTORY = """query ($since: DateTime!, $till: DateTime!, $limit: Int!) {
  EVM(network: base) {
    DEXPoolSlippages(
      limit: {count: $limit}
      orderBy: [{ascending: Block_Number}, {ascending: Transaction_Index}, {ascending: Log_Index}]
      where: {
        Block: {Time: {since: $since, before: $till}}
        Price: {SlippageBasisPoints: {in: [0, 10]}}
      }
    ) {%s
    }
  }
}""" % FIELDS

PAIR = """query ($tokens: [String!]) {
  EVM(network: base) {
    DEXPoolSlippages(
      limit: {count: 1000}
      limitBy: {by: [Price_Pool_SmartContract, Price_Pool_PoolId, Price_SlippageBasisPoints], count: 1}
      orderBy: [{descending: Block_Number}, {descending: Transaction_Index}, {descending: Log_Index}]
      where: {
        Price: {
          SlippageBasisPoints: {in: [0, 10]}
          Pool: {
            CurrencyA: {SmartContract: {in: $tokens}}
            CurrencyB: {SmartContract: {in: $tokens}}
          }
        }
      }
    ) {%s
    }
  }
}""" % FIELDS

STREAM = """subscription {
  EVM(network: base) {
    DEXPoolSlippages(where: {Price: {SlippageBasisPoints: {in: [0, 10]}}}) {%s
    }
  }
}""" % FIELDS

# The same stream for pools whose two tokens are both in a list.
STREAM_TOKENS = """subscription ($tokens: [String!]) {
  EVM(network: base) {
    DEXPoolSlippages(
      where: {
        Price: {
          SlippageBasisPoints: {in: [0, 10]}
          Pool: {
            CurrencyA: {SmartContract: {in: $tokens}}
            CurrencyB: {SmartContract: {in: $tokens}}
          }
        }
      }
    ) {%s
    }
  }
}""" % FIELDS


def token():
    key = os.environ.get("BITQUERY_TOKEN", "").strip()
    if not key:
        sys.exit("Set BITQUERY_TOKEN to your Bitquery access token.")
    return key


def call(query, variables=None, timeout=180, tries=4):
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    for attempt in range(tries):
        req = urllib.request.Request(API, data=body, headers={
            "Content-Type": "application/json", "Authorization": "Bearer " + token()})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                out = json.loads(r.read())
            if out.get("errors"):
                raise RuntimeError(out["errors"][0].get("message", "query error"))
            return out["data"]
        except (urllib.error.URLError, TimeoutError, RuntimeError) as e:
            if attempt == tries - 1:
                raise
            print("retry after: %s" % e, file=sys.stderr)
            time.sleep(2 + 3 * attempt)


def norm(address):
    a = (address or "").lower()
    return a if a.startswith("0x") else "0x" + a


def epoch(iso):
    return dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def iso(ts):
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Pool:
    __slots__ = ("key", "dex", "pair", "symbols", "price", "fee", "sell0", "sell1", "block")

    def __init__(self, key, dex, pair, symbols):
        self.key, self.dex, self.pair, self.symbols = key, dex, pair, symbols
        self.price = None    # token1 per token0, the pool's spot price
        self.fee = None      # pool fee as a fraction of the amount paid in
        self.sell0 = 0.0     # USD of token0 the pool takes inside the first step
        self.sell1 = 0.0     # USD of token1 the pool takes inside the first step
        self.block = 0


def best_gap(pools, min_usd):
    """Cheapest pool to buy token0 in, dearest pool to sell it in, after both fees."""
    ok = [p for p in pools if p.price is not None and p.fee is not None
          and max(p.sell0, p.sell1) >= min_usd]
    if len(ok) < 2:
        return None
    mid = statistics.median(p.price for p in ok)
    lo = hi = None
    a = b = 0.0
    for p in ok:
        if not mid / 2 <= p.price <= mid * 2:
            continue                         # a nearly empty pool can sit at any price: skip it
        if p.sell1 >= min_usd:
            v = (1 - p.fee) / p.price        # token0 received for one token1
            if v > a:
                a, lo = v, p
        if p.sell0 >= min_usd:
            v = p.price * (1 - p.fee)        # token1 received for one token0
            if v > b:
                b, hi = v, p
    if lo is None or hi is None or lo is hi:
        return None
    return a * b - 1, lo, hi, min(lo.sell1, hi.sell0)


class Scanner:
    """Keeps the last state of every pool and checks each pair at the end of a block."""

    def __init__(self, thresholds=(100,), record_from=0.0, on_event=None):
        self.thresholds = tuple(thresholds)
        self.record_from = record_from
        self.on_event = on_event
        self.pools, self.pairs = {}, {}
        self.touched = set()
        self.block, self.time = None, 0.0
        self.first_block = self.first_time = None
        self.open = {t: {} for t in self.thresholds}
        self.gaps = []
        self.rows = self.bad_rows = 0

    def feed(self, row):
        number, when = int(row["Block"]["Number"]), epoch(row["Block"]["Time"])
        if self.block is not None and number < self.block:
            number, when = self.block, self.time    # a row that arrives late counts in the current block
        if self.block is not None and number != self.block:
            self.end_block()
        self.block, self.time = number, when
        if self.first_block is None:
            self.first_block, self.first_time = self.block, self.time
        self.rows += 1
        p = row["Price"]
        a, b = norm(p["Pool"]["CurrencyA"]["SmartContract"]), norm(p["Pool"]["CurrencyB"]["SmartContract"])
        if a == b:
            return
        flip = a > b
        pair = (b, a) if flip else (a, b)
        # Uniswap v4 keeps many pools in one contract, so the pool id is part of the key.
        key = norm(p["Pool"]["SmartContract"]) + ":" + (p["Pool"]["PoolId"] or "0x")
        pool = self.pools.get(key)
        if pool is None:
            sa, sb = p["Pool"]["CurrencyA"]["Symbol"] or "?", p["Pool"]["CurrencyB"]["Symbol"] or "?"
            pool = Pool(key, p["Dex"]["ProtocolName"], pair, (sb, sa) if flip else (sa, sb))
            self.pools[key] = pool
            self.pairs.setdefault(pair, {})[key] = pool
        ab, ba = p["AtoB"], p["BtoA"]
        if p["SlippageBasisPoints"] == 0:
            pa, pb = ab["Price"] or 0, ba["Price"] or 0
            if pa <= 0 or pb <= 0 or abs(pa * pb - 1) > 0.001:
                pool.price = None            # the two directions disagree: skip the row
                self.bad_rows += 1
            else:
                pool.price = pb if flip else pa
        else:
            fees = []
            for side in (ab, ba):
                if (side["MaxAmountIn"] or 0) > 0 and (side["Price"] or 0) > 0:
                    fees.append(1 - (side["MinAmountOut"] or 0) / side["MaxAmountIn"] / side["Price"])
            fee = sum(fees) / len(fees) if fees else None
            # A fee that reads as zero is a fee the table cannot see (a Uniswap v4
            # hook, for example), so the pool is left out until a fee shows.
            pool.fee = fee if fee is not None and MIN_FEE <= fee <= MAX_FEE else None
            usd_a, usd_b = ab["MaxAmountInInUSD"] or 0.0, ba["MaxAmountInInUSD"] or 0.0
            pool.sell0, pool.sell1 = (usd_b, usd_a) if flip else (usd_a, usd_b)
        pool.block = number
        self.touched.add(pair)

    def end_block(self):
        for pair in self.touched:
            pools = self.pairs[pair].values()
            if len(pools) < 2:
                continue
            for thr in self.thresholds:
                found = best_gap(pools, thr)
                cur = self.open[thr].get(pair)
                if found and found[0] > 0:
                    net, lo, hi, size = found
                    if cur is None:
                        cur = {"min_usd": thr, "pair": "/".join(lo.symbols), "token0": pair[0], "token1": pair[1],
                               "open_time": self.time, "open_block": self.block, "peak": 0.0,
                               "counted": self.time >= self.record_from}
                        self.open[thr][pair] = cur
                        new = True
                    else:
                        new = False
                    if net > cur["peak"]:
                        cur.update(peak=net, size_usd=size, buy_pool=lo.key, buy_dex=lo.dex, buy_fee=lo.fee,
                                   sell_pool=hi.key, sell_dex=hi.dex, sell_fee=hi.fee)
                    if new and self.on_event:
                        self.on_event("OPEN", cur, self)
                elif cur is not None:
                    self.close(thr, pair, True)
        self.touched.clear()

    def close(self, thr, pair, closed):
        g = self.open[thr].pop(pair)
        g["close_block"], g["close_time"], g["closed"] = self.block, self.time, closed
        g["blocks"] = self.block - g["open_block"]
        if g["counted"]:
            self.gaps.append(g)
        if closed and self.on_event:
            self.on_event("CLOSE", g, self)

    def finish(self):
        self.end_block()
        for thr in self.thresholds:
            for pair in list(self.open[thr]):
                self.close(thr, pair, False)

    def block_seconds(self):
        if not self.block or self.block == self.first_block:
            return 0.0
        return (self.time - self.first_time) / (self.block - self.first_block)


def history(since, till, step=300, limit=90000):
    """Yield rows between two times, oldest first, in pages of a few minutes."""
    t = since
    while t < till:
        end = min(t + step, till)
        rows = call(HISTORY, {"since": iso(t), "till": iso(end), "limit": limit})["EVM"]["DEXPoolSlippages"]
        if len(rows) >= limit and step > 15:
            step //= 2                       # page was cut: ask for a shorter one
            continue
        yield from rows
        t = end


COLUMNS = ["min_usd", "pair", "open_time", "open_block", "close_block", "blocks", "seconds", "closed",
           "peak_pct", "size_usd", "gross_usd", "buy_dex", "buy_fee_pct", "buy_pool",
           "sell_dex", "sell_fee_pct", "sell_pool", "token0", "token1"]


def gap_rows(gaps, block_s):
    rows = []
    for g in sorted(gaps, key=lambda g: (g["min_usd"], g["open_block"])):
        rows.append(dict(zip(COLUMNS, [
            g["min_usd"], g["pair"], iso(g["open_time"]), g["open_block"], g["close_block"], g["blocks"],
            round(g["blocks"] * block_s, 1), int(g["closed"]), round(100 * g["peak"], 4),
            round(g["size_usd"]), round(g["peak"] * g["size_usd"], 2), g["buy_dex"],
            round(100 * g["buy_fee"], 4), g["buy_pool"], g["sell_dex"], round(100 * g["sell_fee"], 4),
            g["sell_pool"], g["token0"], g["token1"]])))
    return rows


def write_csv(path, rows):
    f = sys.stdout if path == "-" else open(path, "w", newline="")
    w = csv.DictWriter(f, COLUMNS)
    w.writeheader()
    w.writerows(rows)
    if path != "-":
        f.close()


def summarise(rows, hours):
    """rows: dicts with min_usd, blocks, seconds, closed, peak_pct, gross_usd, pair."""
    out = []
    for thr in sorted({float(r["min_usd"]) for r in rows}):
        mine = [r for r in rows if float(r["min_usd"]) == thr]
        done = [r for r in mine if int(r["closed"])]
        secs = [float(r["seconds"]) for r in done]
        blocks = [int(r["blocks"]) for r in done]
        out.append({
            "min_usd": thr, "gaps": len(mine), "per_hour": round(len(mine) / hours, 1) if hours else None,
            "pairs": len({r["pair"] + r.get("token0", "") + r.get("token1", "") for r in mine}),
            "still_open": len(mine) - len(done),
            "median_seconds": statistics.median(secs) if secs else None,
            "median_blocks": statistics.median(blocks) if blocks else None,
            "one_block_share": round(sum(1 for b in blocks if b <= 1) / len(blocks), 3) if blocks else None,
            "median_peak_pct": round(statistics.median(float(r["peak_pct"]) for r in mine), 4) if mine else None,
            "gross_usd": round(sum(float(r["gross_usd"]) for r in mine), 2),
        })
    return out


def print_summary(summary, hours):
    print("window: %.2f hours" % hours)
    print("%10s %8s %9s %7s %12s %12s %10s %12s" % (
        "min size", "gaps", "per hour", "pairs", "median open", "one block", "median %", "gross USD"))
    for s in summary:
        print("%10s %8d %9s %7d %12s %12s %10s %12s" % (
            "$%d" % s["min_usd"], s["gaps"], s["per_hour"], s["pairs"],
            "-" if s["median_seconds"] is None else "%.1f s" % s["median_seconds"],
            "-" if s["one_block_share"] is None else "%.0f%%" % (100 * s["one_block_share"]),
            s["median_peak_pct"], "{:,.0f}".format(s["gross_usd"])))


def cmd_replay(args):
    since, till = epoch(args.since), epoch(args.till)
    sc = Scanner([float(x) for x in args.min_usd.split(",")], record_from=since)
    started, last = time.time(), 0
    for row in history(since - 60 * args.warmup, till):
        sc.feed(row)
        if sc.time - last >= 3600:
            last = sc.time
            print("  at %s, %d rows, %d pools" % (iso(sc.time), sc.rows, len(sc.pools)), file=sys.stderr, flush=True)
    sc.finish()
    block_s = sc.block_seconds()
    hours = (till - since) / 3600
    rows = gap_rows(sc.gaps, block_s)
    summary = summarise(rows, hours)
    multi = sum(1 for p in sc.pairs.values() if len(p) > 1)
    print("rows %d, pools %d, pairs %d, pairs with 2+ pools %d, skipped rows %d, block time %.2f s, took %.0f s" % (
        sc.rows, len(sc.pools), len(sc.pairs), multi, sc.bad_rows, block_s, time.time() - started))
    print_summary(summary, hours)
    write_csv(args.out, rows)
    if args.out != "-":
        print("gaps written to %s" % args.out)


def cmd_stats(args):
    rows = list(csv.DictReader(open(args.file)))
    if not rows:
        sys.exit("no gaps in %s" % args.file)
    hours = args.hours or (max(epoch(r["open_time"]) for r in rows) - min(epoch(r["open_time"]) for r in rows)) / 3600
    print_summary(summarise(rows, hours), hours)


def short(key):
    contract, pool_id = key.split(":")
    tail = "" if pool_id in ("0x", "") else " #" + pool_id[2:8]
    return contract[:6] + ".." + contract[-4:] + tail


def cmd_pair(args):
    rows = call(PAIR, {"tokens": [norm(args.token_a), norm(args.token_b)]})["EVM"]["DEXPoolSlippages"]
    sc = Scanner([args.min_usd])
    for row in reversed(rows):
        sc.feed(row)
    sc.end_block()
    pools = sorted((p for p in sc.pools.values() if p.price), key=lambda p: -max(p.sell0, p.sell1))
    if not pools:
        sys.exit("no pool of this pair had an event in the real-time window")
    print("%s, %d pools, block %d" % ("/".join(pools[0].symbols), len(pools), sc.block))
    print("%-22s %-22s %16s %8s %14s %14s" % ("dex", "pool", "price", "fee %", "sell0 USD", "sell1 USD"))
    for p in pools:
        print("%-22s %-22s %16.8g %8s %14s %14s" % (
            p.dex, short(p.key), p.price, "-" if p.fee is None else "%.3f" % (100 * p.fee),
            "{:,.0f}".format(p.sell0), "{:,.0f}".format(p.sell1)))
    found = best_gap(pools, args.min_usd)
    if found is None:
        print("fewer than two pools pass the $%d size filter" % args.min_usd)
    else:
        net, lo, hi, size = found
        print("best route: buy on %s %s, sell on %s %s, %.4f%% after fees, size $%s -> %s" % (
            lo.dex, short(lo.key), hi.dex, short(hi.key), 100 * net, "{:,.0f}".format(size),
            "GAP" if net > 0 else "no gap"))


async def stream(query, variables, on_row, seconds):
    """Feed every row of a subscription to on_row for a number of seconds. Returns bytes received."""
    import websockets                        # pip install websockets
    url = WSS + "?token=" + token()
    start = {"type": "start", "id": "1", "payload": {"query": query, "variables": variables or {}}}
    deadline, received = time.time() + seconds, 0
    while time.time() < deadline:
        try:
            async with websockets.connect(url, subprotocols=["graphql-ws"], max_size=None) as ws:
                await ws.send(json.dumps({"type": "connection_init"}))
                await ws.send(json.dumps(start))
                while time.time() < deadline:
                    raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    received += len(raw)
                    msg = json.loads(raw)
                    if msg.get("type") == "data":
                        for row in msg["payload"]["data"]["EVM"]["DEXPoolSlippages"]:
                            on_row(row)
                    elif msg.get("type") == "error":
                        sys.exit("stream error: %s" % json.dumps(msg.get("payload"))[:300])
        except (websockets.ConnectionClosed, asyncio.TimeoutError, OSError):
            print("stream dropped, reconnecting", file=sys.stderr)
            await asyncio.sleep(1)
    return received


def cmd_live(args):
    lags = []

    def on_event(kind, g, sc):
        stamp = iso(sc.time)[11:19]
        if kind == "OPEN":
            print("%s OPEN   %-18s %8.4f%%  $%-9s buy %s %s  sell %s %s" % (
                stamp, g["pair"][:18], 100 * g["peak"], "{:,.0f}".format(g["size_usd"]),
                g["buy_dex"], short(g["buy_pool"]), g["sell_dex"], short(g["sell_pool"])), flush=True)
        else:
            print("%s CLOSE  %-18s after %d blocks, peak %.4f%%" % (
                stamp, g["pair"][:18], g["blocks"], 100 * g["peak"]), flush=True)

    tokens = [norm(t) for t in args.tokens.split(",")] if args.tokens else None
    sc = Scanner([args.min_usd], on_event=None)
    now = time.time()
    print("loading the last %d minutes of pool state..." % args.warmup, file=sys.stderr)
    for row in history(now - 60 * args.warmup, now):
        pool = row["Price"]["Pool"]
        if tokens and not (norm(pool["CurrencyA"]["SmartContract"]) in tokens
                           and norm(pool["CurrencyB"]["SmartContract"]) in tokens):
            continue
        sc.feed(row)
    sc.end_block()
    print("%d pools loaded, %d gaps open. Streaming." % (len(sc.pools), len(sc.open[args.min_usd])), flush=True)
    sc.on_event, sc.record_from = on_event, sc.time
    sc.gaps.clear()
    for g in sc.open[args.min_usd].values():
        g["counted"] = False

    seen = {"rows": 0, "block": 0}

    def on_row(row):
        seen["rows"] += 1
        if int(row["Block"]["Number"]) > seen["block"]:
            seen["block"] = int(row["Block"]["Number"])
            lags.append(time.time() - epoch(row["Block"]["Time"]))
        sc.feed(row)

    started = time.time()
    query, variables = (STREAM_TOKENS, {"tokens": tokens}) if tokens else (STREAM, None)
    received = asyncio.run(stream(query, variables, on_row, 60 * args.minutes))
    rows, took = seen["rows"], time.time() - started
    sc.finish()
    hours = took / 3600
    print("\n%d rows in %.0f s (%.0f a second), %d blocks, median delay %.1f s behind the block time" % (
        rows, took, rows / took, len(lags), statistics.median(lags)))
    print("%.1f MB received, %.2f GB an hour at this rate" % (received / 1e6, received / 1e9 / hours))
    rows = gap_rows(sc.gaps, sc.block_seconds())
    print_summary(summarise(rows, hours), hours)
    if args.out:
        write_csv(args.out, rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("pair", help="every pool of one pair, right now")
    p.add_argument("token_a")
    p.add_argument("token_b")
    p.add_argument("--min-usd", type=float, default=100)
    p.set_defaults(fn=cmd_pair)
    p = sub.add_parser("live", help="live table of gaps from the stream")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--warmup", type=int, default=10, help="minutes of history to load first")
    p.add_argument("--min-usd", type=float, default=100)
    p.add_argument("--tokens", help="only pools whose two tokens are both in this comma separated list")
    p.add_argument("--out", help="write the gaps seen to this CSV file")
    p.set_defaults(fn=cmd_live)
    p = sub.add_parser("replay", help="measure gaps over a past window")
    p.add_argument("--since", required=True)
    p.add_argument("--till", required=True)
    p.add_argument("--warmup", type=int, default=60, help="minutes of history to load before the window")
    p.add_argument("--min-usd", default="100", help="size filters in USD, comma separated")
    p.add_argument("--out", default="gaps.csv")
    p.set_defaults(fn=cmd_replay)
    p = sub.add_parser("stats", help="gaps per hour and median time open, from a CSV")
    p.add_argument("file")
    p.add_argument("--hours", type=float)
    p.set_defaults(fn=cmd_stats)
    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
