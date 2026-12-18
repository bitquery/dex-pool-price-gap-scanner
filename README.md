# DEX pool price-gap scanner

Finds token pairs on Base that trade in two or more pools at prices further apart than the two pool fees. It reads the pool price tables from the [Bitquery API](https://docs.bitquery.io/docs/blockchain/Base/base-slippage-api/), live over a WebSocket or from history. It is one Python file. It prints data and signals only. There is no order code.

| Command | What it does |
| --- | --- |
| `pair TOKEN_A TOKEN_B` | Every pool of one pair right now: spot price, fee, size, and the best route between two pools |
| `live --minutes 10` | Streams every pool on Base and prints a line when a gap opens and when it closes |
| `replay --since ... --till ...` | Replays a past window and counts gaps per hour and how long each stayed open |
| `stats gaps.csv` | The same summary from a saved gap file |

The article that walks through the build and the numbers: [Crypto arbitrage scanner for DEX pools](https://bitquery.io/blog/dex-pool-arbitrage-scanner).

## How it works

```mermaid
flowchart LR
    A[Pool price tables<br/>one row per pool event] --> B[Latest state per pool<br/>spot price, fee, size]
    B --> C[Group pools<br/>by token pair]
    C --> D[Best route per pair<br/>after both fees]
    D --> E[Gap opens or closes<br/>checked every block]
    E --> F[Terminal lines<br/>and gaps.csv]
```

- **Spot price.** The row at price level 0 is the pool's own price after its last event.
- **Fee.** The row at level 10 gives the most you can pay in and the least you get out. The fee is what is missing between that ratio and the row's price. It follows pools whose fee changes during the day.
- **Size.** The amount in USD that fits inside level 10. A pool counts only when that amount passes `--min-usd` (default $100) on the side the route needs.
- **Gap.** For each pair the scanner picks the cheapest pool to buy in and the dearest pool to sell in. A gap is open while `sell price / buy price × (1 − buy fee) × (1 − sell fee)` is above 1.
- **When.** State is checked at the end of every block the pair had an event in. A gap that opens and closes inside one block is not seen.
- Pools whose fee reads as zero are skipped. The fee is charged somewhere the table cannot see.
- A pool whose price is more than twice the pair's median price, or under half of it, is skipped. A nearly empty pool can sit at any price.

## Run it

Get an access token from your [Bitquery account](https://account.bitquery.io/user/api_v2/access_tokens).

```bash
export BITQUERY_TOKEN=your_access_token
python3 gapscan.py pair 0x4200000000000000000000000000000000000006 0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913
python3 gapscan.py replay --since 2026-12-17T00:00:00Z --till 2026-12-17T06:00:00Z
python3 gapscan.py stats gaps.csv
```

The live command needs one package and a plan with streams:

```bash
pip install -r requirements.txt
python3 gapscan.py live --minutes 10
```

To stream only some tokens, pass their addresses. Only pools whose two tokens are both in the list are sent:

```bash
python3 gapscan.py live --minutes 10 --tokens 0x4200000000000000000000000000000000000006,0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913,0xcbB7C0000aB88B473b1f5aFd9ef808440eed33Bf
```

`replay` reads the real-time dataset, which held about four days of pool events when this was written. Pass several size filters at once with `--min-usd 1,100,1000,10000`.

## What a run looks like

Real output from 18 December 2026 is in [sample-output.txt](sample-output.txt). The gaps of 17 December 2026 at the $100 filter, 14,967 rows, are in [gaps-2026-12-17.csv](gaps-2026-12-17.csv).

| 17 Dec 2026, UTC day, Base | $100 filter | $1,000 filter | $10,000 filter |
| --- | --- | --- | --- |
| Gaps above fees | 14,967 | 4,261 | 1,543 |
| Per hour | 624 | 178 | 64 |
| Pairs | 48 | 15 | 6 |
| Median time open | 0.8 s | 0.6 s | 1.4 s |
| Median gap after fees | 0.009% | 0.005% | 0.003% |

## Files

- `gapscan.py`: the scanner. Every query is a constant at the top of the file.
- `queries/`: the same queries as `.graphql` files, plus three used in the article. Paste any of them into the [Bitquery IDE](https://ide.bitquery.io).
- `gaps-2026-12-17.csv`: one row per gap, with both pools, both fees, the peak gap and the size.
- `sample-output.txt`: terminal output of each command.

## Limits

- The gap is measured at the spot price. A real trade moves the price, so the `gross_usd` column is an upper bound before price impact and gas.
- Only DEX protocols that have a pool price table are covered. On the test day those were Uniswap v2, v3 and v4, Aerodrome v2 and Slipstream, PancakeSwap v3 and Infinity, Solidly v3 and Topaz.
- It does not check whether a token taxes transfers or blocks sells. A gap that stays open for minutes is a reason to look at the token, not a trade.
- Rows are handled in block order. A row with an older block number is counted in the current block.
- Tested on Base only.
