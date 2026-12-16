# InvestRight one-minute capture

Use the project's existing Python environment and InvestRight login. The recorder reads
the mapped NSE instruments from token_map.json. No historical API is assumed.

1. Run `python auth.py` if a new InvestRight session is needed.
2. Before 09:15 IST run `python -u stream_tracker.py --record-only` and keep it open
   through 15:30 IST each regular trading day. This mode does not initialize a trader.
   The normal tracker also records bars. Use one recorder at a time.
3. Run `python backtest_ranked.py --coverage` or add a date like `2026-12-17`.
   Inspect missing symbols and gaps. The full-session reference is 375 minutes.
4. After at least two recorded sessions run `python backtest_ranked.py all`. The first
   session supplies prior bars. The optional `--refresh` requests the HDFC security
   master for previous closes only. The old download flags exit with an explanation.

## Data limits

* The new SQLite database, investright_1m.sqlite3, only accepts bars tagged
  HDFC_INVESTRIGHT_WS with observed quotes. The original hdfc_history_cache.pkl
  has no reliable per-bar provenance and is never imported, updated or removed.
* Local wall-clock receipt time in IST assigns each quote to a minute. Prices are
  sampled last trades and volume is the difference in cumulative volume. These can
  differ from exchange candles. The opening minute assumes a zero starting volume
  if the first quote arrives in the first 15 seconds. The feed can include auction volume.
* Empty minutes remain missing. After a silent minute or a reconnect, the first
  observed minute can be reserved for rebuilding the volume baseline. A missed
  price path cannot be recovered by refreshing previous closes. Special trading
  sessions outside normal hours are unsupported. Watch the clock and quote counter.
* A warning about a missing closing candle means an estimated EOD price is still
  in that backtest. Check the underlying trade before relying on the result.
* This archive grows over time. Back it up while the tracker is stopped. Existing
  local signal settings and live order handling are unchanged. Run
  `python -m unittest -v test_investright` for offline regression checks.
