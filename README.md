# Liquidity MM

Liquidity MM is a two-sided, inventory-aware market maker for spot crypto, written in
Python. It quotes one passive bid and one passive ask, skews them by inventory and
widens them with volatility. Most of the code exists to test, before any money is at
risk, whether those quotes would have been filled and whether the fills would have
paid.

It records public order books and trades from Kraken or MEXC, replays them through a
paper engine with a queue model, and runs fee and parameter sweeps over the recorded
tape. A separate live mode sends real post-only orders to Kraken Spot behind two
consent gates.

The software does not implement grid ladders, volume fabrication or wash trading.

## Status

This is version 0.6.2. Paper research works on recorded Kraken and MEXC data. The live Kraken
adapter has been tested against a fault-injecting mock exchange and a read-only
account check, and has not been certified by an end-to-end live trading run. Treat
every paper fill as an estimate: public book snapshots do not show the real exchange
queue.

## Install

It needs Python 3.11 or newer on Linux or WSL.

```bash
git clone https://github.com/ChronoCoders/liquidity-MM.git
cd liquidity-MM
python3 -m venv .venv
source .venv/bin/activate
python -m pip install pip==26.3
python -m pip install -e '.[marketdata,dev]'
./gate.sh
```

Pip is pinned first because a new venv inherits the pip bundled with the system
Python, and some of those versions carry known advisories that the gate's audit step
would report. The `marketdata` extra installs CCXT. The `dev` extra pins ruff, mypy
and pip-audit.

`gate.sh` runs every check, prints one PASS or FAIL line per step and exits non-zero
if any step failed. It covers compilation, lint, formatting, strict typing, the unit
tests, a dependency audit with a positive control, and replays of the bundled sample
data.

## Try it without a network

```bash
python -m liquidity_mm demo --ticks 500 --out runs/demo
python -m liquidity_mm --config examples/paper_config.json \
  replay --file examples/ticks.jsonl --out runs/replay
```

`demo` drives the paper engine with a seeded synthetic market. `replay` runs it over
a recorded tick file. Both write an event log, a fill list and a report into the
output directory.

## Record a public market

`watch` polls a public order book and trade feed, quotes on paper and writes every
tick to `market_ticks.jsonl` so the run can be replayed later. It needs no account
and no API key.

```bash
python -m liquidity_mm --config examples/paper_config.json \
  watch --venue kraken --with-trades --queue-model --book-depth 100 \
  --ticks 2880 --poll-seconds 5 --out runs/kraken-watch

python -m liquidity_mm --config examples/mexc_paper_config.json \
  watch --venue mexc --with-trades --queue-model --book-depth 100 \
  --ticks 6000 --poll-seconds 2 --out runs/mexc-watch
```

Kraken trades are read with Kraken's own nanosecond cursor. MEXC returns its most
recent trades with no IDs and no cursor, so each MEXC poll has to overlap the one
before it. A poll that cannot reach back far enough is stored as `overlap_gap` and
produces no flow and no paper fills. MEXC trades that the exchange reserves for
retail price improvement are dropped, because an API quote could never have traded
with them. Poll MEXC fast enough that gaps stay rare: they cluster in fast moves,
which is exactly when fills are most adverse, so a gappy tape flatters the result.

A poll that fails outright is written into the tick file as a `data_error` record.
Replay pauses the paper engine at that point, the same way the live watch did.

## Analyse a recording

```bash
python -m liquidity_mm --config examples/paper_config.json \
  backtest --file runs/kraken-watch/market_ticks.jsonl --out runs/fees \
  --fee-grid-bps 0,5,10,20,40 --adverse-cost-grid-bps 1,5

python -m liquidity_mm --config examples/paper_config.json \
  sweep --file runs/kraken-watch/market_ticks.jsonl --out runs/sweep

python -m liquidity_mm --config examples/paper_config.json \
  queue-audit --file runs/kraken-watch/market_ticks.jsonl --out runs/queue

python -m liquidity_mm --config examples/book_aware_config.json \
  book-compare --file runs/kraken-watch/market_ticks.jsonl --out runs/book
```

`backtest` re-simulates the whole tape at each maker fee and adds an ex-post adverse
cost stress. Compare `excess_vs_hold_quote` across scenarios: it measures the
strategy against simply holding the opening inventory, so a price move alone does
not show up as profit. `sweep` compares spread, refresh and quote lifetime settings
on the same tape. `queue-audit` traces the visible depth ahead of each paper order.
`book-compare` runs the baseline and the order-book-aware pricing side by side.

A file named `market_ticks.jsonl` is treated as a captured run. It must sit next to
the finalized `events.jsonl` and `report.json` of that run, and both logs must agree
on every failed poll. Files over 128 MB are refused, so split long recordings into
segments.

The paper queue model follows price priority. A print at a better price than the
quote eats the better-priced depth recorded at placement. A print at the quote price
proves that depth is gone and then consumes same-price depth ahead of the quote. A
print through the quote fills what remains of it.

## Dashboard

```bash
python -m liquidity_mm dashboard --run runs/kraken-watch --port 8765
```

Open `http://127.0.0.1:8765`. The page only reads local run files. It cannot send,
cancel or change an order. To watch a run on a remote server, forward the port over
SSH with `ssh -t -L 8765:127.0.0.1:8765` and start the dashboard there.

## Live trading on Kraken

Live mode sends real orders. Run it only after reviewing the code yourself, on a
dedicated Kraken Spot account or subaccount that nothing else trades on, with money
you can afford to lose. MEXC is supported for paper recording only.

### Read-only check

Create an API key with Query Funds and Query Open Orders & Trades. Never grant
withdrawal rights. Keep the key out of files, command arguments and history:

```bash
read -rsp 'Kraken API key: ' KRAKEN_API_KEY; echo
read -rsp 'Kraken API secret: ' KRAKEN_API_SECRET; echo
export KRAKEN_API_KEY KRAKEN_API_SECRET
python -m liquidity_mm --config examples/live_spot_config.json live-check
unset KRAKEN_API_KEY KRAKEN_API_SECRET
```

`live-check` reads the market, the account's open orders, the balances and the
account's real maker fee. It places nothing and arms nothing. An asset the account
does not hold is reported as zero, since Kraken leaves it out of the balance
response. `public-check` runs the same market initialization with no key at all and
names the stage that failed if the network blocks it.

### Live run

A live key additionally needs Create & Modify Orders and Cancel & Close Orders.

```bash
export LIQUIDITY_MM_LIVE=YES
python -m liquidity_mm --config examples/live_spot_config.json live \
  --arm-live I_UNDERSTAND_LIVE_ORDERS \
  --max-order-notional-quote 35 --max-drawdown-quote 10 \
  --cycles 10 --poll-seconds 10 --out runs/kraken-live
```

To stop it from another terminal, create the stop file. It is checked once per
cycle.

```bash
touch runs/kraken-live/STOP
```

Afterwards run `unset LIQUIDITY_MM_LIVE` and check Kraken for open orders by hand,
especially after an error.

### What live mode guarantees

- It refuses to start unless `LIQUIDITY_MM_LIVE=YES` is set and the exact
  `--arm-live` phrase is given, with per-order and drawdown caps no looser than the
  configuration. Every other command is paper only.
- The account must have no open orders anywhere before arming. A run lasts 1 to 500
  cycles at 5 to 20 seconds each. A lock file stops a second session on the same key.
- Orders are post-only GTC limit orders with a 32-character hex client ID. Market
  orders, margin and leverage are not supported.
- Quotes never sit closer to mid than the larger of the configured and the account
  maker fee plus `book_min_edge_bps`. This keeps each quote clear of the fee, which
  says nothing about whether it will profit.
- Prices and sizes use Kraken's tick and lot size. If exchange rounding would still
  change a quote, the run halts before sending it. Minimum size, available funds,
  position, notional, drawdown and action-rate limits are checked before every
  order, and a quote may not cross the book.
- Every order is preceded by an fsynced `create_intent` audit entry. Fills come from
  private order queries and are never inferred from public trades. Realised PnL and
  fee totals stay unknown until reconciled against the account ledger.
- Unknown orders, contradictory statuses, fill quantities that go backwards, a
  missing book or any adapter error halt the run. A cancelled order must be
  confirmed closed before it is replaced.
- Kraken's server-side `cancelAllOrdersAfter(60000)` is renewed every cycle and
  again just before orders are sent. If a renewal comes 30 seconds or more after the
  previous one, the run halts. With CCXT's Kraken rate limits and no network delay,
  renewals were measured at most 22.2 seconds apart. Shutdown cancels every order on
  the account, confirms none remain, and only then disarms the timer. If it cannot
  confirm, the timer stays armed and the process exits with an error.

### Known limitations

REST book snapshots can be stale and are not atomic. Network latency is not modelled.
The maker fee is read once at the start of a run and may change during it. Order data
from the exchange can arrive without complete fill or fee details. A process killed
after Kraken accepts an order but before the acknowledgement arrives relies on the
server-side cancel timer. There is no daemon, no redundancy, no hardware signing and
no independent security audit. Mocked tests are not evidence that the live Kraken
order flow works end to end.

## References

- Kraken Spot Add Order: https://docs.kraken.com/api/docs/rest-api/add-order/
- Kraken Spot Cancel All Orders After: https://docs.kraken.com/api/docs/rest-api/cancel-all-orders-after/
- Kraken API key permissions: https://support.kraken.com/articles/how-to-create-an-api-key-on-kraken-pro
- CCXT Kraken: https://docs.ccxt.com/docs/exchanges/kraken

## License

The code is released under the MIT License, see [LICENSE](LICENSE).
