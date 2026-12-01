# Liquidity MM: risk-controlled paper market making

A Python spot-market-making research and evaluation system. **Paper-only by design.**
No exchange order endpoints, private APIs, trading credentials, fake-volume generation,
self-crossed fills, market-manipulation routines, or live execution are present.

The project includes:

- Passive two-sided quotes, rounded to configured tick and lot sizes.
- Inventory-skewed reservation prices and EWMA volatility spread expansion.
- Spot wallet base and quote reservations, maximum base exposure, per-order notional
  limit, minimum notional, and fee-aware buying power.
- Post-only and own-order crossing checks at order admission.
- Kill switch for drawdown, unusual price jumps, data gaps, timestamp regressions,
  unexpected symbols, and repeated market-data errors.
- Price-sensitive cancel/replace behavior, quote lifetime, order action budget,
  and full audit events.
- Explicit external aggressor flow and separately labeled, **hypothetical** paper fills.
- Five-minute external volume analytics; paper fills are NEVER added to reported
  external volume.
- Offline deterministic demo, historical JSONL replay, read-only optional CCXT
  public order-book poller, and CSV/JSON audit exports.

## Quickstart

Python 3.11 or newer. Offline demo and tests use standard library only.

```bash
python -m pip install -e .
python -m liquidity_mm demo --ticks 100 --out runs/demo
python -m liquidity_mm --config examples/paper_config.json replay --file examples/ticks.jsonl --out runs/replay
python -m unittest discover -s tests -v
```

For a read-only real-market order-book feed (internet and optional dependency required):

```bash
python -m pip install -e '.[marketdata]'
python -m liquidity_mm --config examples/paper_config.json watch --venue kraken --ticks 10 --poll-seconds 5 --out runs/watch
# Optional exchange-reported 24-hour base volume, if available:
python -m liquidity_mm --config examples/paper_config.json watch --venue kraken --ticks 10 --poll-seconds 10 --with-24h-volume --out runs/watch-volume
```

**Important:** Configured `symbol`, `price_tick`, `amount_step`, fees and
minimum notional must match the selected venue; sample defaults are illustrative.
The watch command never creates real orders. A book snapshot does not contain
verified taker-flow volume, therefore watch mode reports zero *observed*
external flow and creates no hypothetical fills; report volume fields are
`null` and coverage is `unavailable`, not a false claim of zero exchange volume. With `--with-24h-volume`, a separate
read-only ticker query may provide `public_reported_24h_base_volume`. It is a
rolling 24-hour venue statistic, **not** 5-minute flow and cannot identify taker
buy/sell direction. Poll it sparingly to respect venue rate limits. Do not
interpret watch-mode fill statistics as measurements of real execution quality.

## Market tick format

A UTF-8 JSONL file with one record per market interval:

```json
{"timestamp":"2026-01-01T00:00:00Z","symbol":"BTC/USDT","best_bid":"59996","best_ask":"60004","external_buy_base":"0","external_sell_base":"0"}
{"timestamp":"2026-01-01T00:00:03Z","symbol":"BTC/USDT","best_bid":"59994","best_ask":"60002","external_buy_base":"0.05","external_sell_base":"0.04","external_buy_high":"60090","external_sell_low":"59900"}
```

- `external_buy_base`: observed aggressive buy volume (base asset), not own bot orders.
- `external_sell_base`: observed aggressive sell volume (base asset).
- `external_buy_high`: maximum execution price among the corresponding aggressive buys.
- `external_sell_low`: minimum execution price among corresponding aggressive sells.
- If an external aggressive volume is positive, its price bound is required.
- The market book is assumed to represent an observation at the same timestamp.
- Decimal market inputs must be JSON strings, not JSON floating-point numbers.
- Do not pass OHLCV candle highs or lows as aggressive trade execution bounds.

**Paper fill model limitations:** The engine does not know queue position,
exchange latencies, competing liquidity ahead of its quotes, adverse selection,
rebates or real venue matching rules. It only creates hypothetical fills when
verified externally supplied taker-price bounds cross a *previously resting*
quote, with a conservative configurable cap on participation. This is a
scenario simulator, not a validated estimate of historical profitability.

When external flow is missing on any tick in the current rolling window,
the reported rolling external volume fields are `null` and coverage is
`partial` or `unavailable` rather than falsely claiming complete observations.

No paper fill contributes to actual public exchange volume. Equity and PnL are
mark-to-market simulation values, not historical or realized live investment
returns. `rolling_5m_external_quote_estimate` uses snapshot mid-price rather
than actual per-trade VWAP and must not be treated as exact notional volume.

## Safety and production boundary

This release is a research-grade **paper** engine, not a production live-trading
system. A production deployment needs venue-specific signed order adapter,
exchange-enforced STP, exchange-native precision/filters, authenticated order
reconciliation, partial-fill handling, idempotent client order IDs, durable
state, disconnected-session reconciliation, cancellation confirmation, clock
synchronization, rate-limit backoff, strict market data sequencing and a
multi-process account-wide risk guard. No such live adapter is included.

Cancellations in paper mode are immediate and no external order state exists.
The max action budget limits normal re-pricing but does not prevent emergency
cancellation. This engine is single-process and assumes only one owned strategy.
The `max_drawdown_quote` threshold uses marked equity high-water since startup.

Orderbook and public-taker-flow data are distinct inputs: the optional CCXT
adapter intentionally does not guess a venue's aggressor-side conventions.

## Repository layout

- `src/liquidity_mm/model.py`: decimal-aware domain types and parsing
- `src/liquidity_mm/config.py`: validated configuration
- `src/liquidity_mm/strategy.py`: inventory maker and quote calculations
- `src/liquidity_mm/broker.py`: non-crossing, fee-aware paper broker
- `src/liquidity_mm/engine.py`: risk, state machine, audit
- `src/liquidity_mm/volume.py`: genuine external-volume analytics
- `src/liquidity_mm/feed.py`: reproducible demo, replay, public book watcher
- `src/liquidity_mm/cli.py`: command line and artifact export
- `tests/`: offline standard-library tests

## Technical references

- CCXT manual (sandbox and order features vary by venue):
  https://github.com/ccxt/ccxt/wiki/manual
- Binance Spot STP FAQ (STP availability and modes are symbol-specific):
  https://developers.binance.me/en/docs/products/spot/faqs/stp_faq
