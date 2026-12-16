# InvestRight paper sessions

This release only supports simulated trading and quote recording. The dedicated
paper command replaces the date-specific paper_dec17.py download. Use one tracker
at a time in the existing virtual environment. No separate file download is needed.

## Run a session

1. Run `python stream_tracker.py --check` offline to test the symbol mapping,
   journal, paper fills, restart and loss halt.
2. On a regular trading day around 09:00 IST, run `python auth.py`.
3. Run `python -u stream_tracker.py --paper` before 09:15 IST. Check for
   PAPER ONLY, successful subscriptions, increasing quote counts and zero errors.
   Keep the terminal and network active until the close sweep at 15:30 IST.
4. Review `logs/paper_YYYY-MM-DD/trades.csv` and `python backtest_ranked.py --coverage`.
   Use the closing rows' trade_pnl values for net rupees. The percentage is gross.
   The closing row already includes entry costs. Skip OPEN rows when summing P&L.

Each date starts with INR 100,000 of simulated capital, one long position,
up to INR 99,500 per slot, at most three entries and a two-stop halt.
If the first filled trade of the day is a TOP GAINER SURGE, the paper
strategy halves that trade's budget to INR 49,750 before rounding down
to whole shares. Unfilled signals do not count as trades. All other entries
use the usual sizing and remaining risk checks. A restart restores the count.
The INR 2,000 gross loss trigger can be exceeded by costs and price jumps.
The trial uses dynamic exits, a 0.1542% cost allowance on buy value and
0.05% slippage per side. Short, catalyst and staircase trades are off.
Running without arguments retains the original paper strategy settings.

The new mode waits two seconds into the next minute. It requires a price
received in the last minute and a reference close for at least 80% of
the mapped universe. Candidate symbols need continuous observed minutes
from 09:15 and a quote from the new minute no more than five seconds old.
Starting late or losing the feed can mean no entries. The simulator attempts
a close on the first quote from 15:29. Flag any interrupted session or
EOD_1530_FALLBACK price as unreliable. Same-day restart restores paper
positions and limits from state.json. Missed prices cannot be recovered.
The session ends at 15:30 and never starts another day automatically.

## Compare sizing and exits offline

After recording consecutive sessions, run `python compare_exits.py`.
This reads only the local InvestRight archive and writes `logs/exits.csv`.
Review prior_session for missing dates and excluded for incomplete trades.
An entire missing session cannot be inferred from this archive. Rankings
depend on available symbols. The tool requires the previous 30 closing
minutes, uses next-minute entries and compares dynamic exits against two
five-minute weakness exits at two slippage assumptions. Compare the
`dynamic` columns (original sizing) with `half_first_top` (current paper
sizing). They use the same exit rules. The optional
`--complete-only` changes the universe with hindsight and writes
`logs/complete_exits.csv`. The standard backtest command retains its
original execution assumptions.

See [the December simulation](research/exit_comparison_20261216.txt) for
the historical Yahoo test. Raw Yahoo data stays outside the application.
Run `python -m unittest -v test_investright test_paper_session` for offline tests.

## First TOP sizing experiment, 16 December 2026

The trial tested smaller first TOP positions after seeing how often these
breakouts reversed. Only the position budget changes. The stock scan is unchanged.
Each row compares matched daily portfolios at INR 100,000 fixed capital,
0.1542% costs on purchases and 0.05% slippage per side. All results are
simulated INR after costs. Drawdown uses daily closing equity.

| Research sample | Sessions | Original net | Half first TOP net | Original green days | Half first TOP green days |
|---|---:|---:|---:|---:|---:|
| Earlier legacy archive, 2–17 Nov | 9 | 2,931 | 4,642 | 4 | 5 |
| Yahoo study, 18 Nov–16 Dec | 19 | 18,710 | 20,229 | 11 | 11 |
| Combined | 28 | 21,641 | 24,871 | 15 | 16 |

Across the combined sample the worst day changed from −2,191 to −1,643,
and closing drawdown fell from 7,561 to 5,465. With 0.10% slippage per
side the totals were 17,983 and 21,301 respectively. Smaller positions
also reduce winning trades. On the Yahoo sample the median day declined
from 588 to 196. Restricting that sample to stocks with full-day coverage
in hindsight reduced the number of green days from 12 to 11 out of 20.

The earlier cache may mix sources. Neither dataset is an independent
forward test. Excluded 3, 4 and 30 November because at least one of the
matched replays had a missing or ambiguous price. Several alternative
rules were explored on the same history, including entry confirmation,
cooldowns and halting after a profit. Treat these numbers as exploratory.
The application only reads InvestRight data for the paper and comparison
commands. Use fresh sessions to evaluate this change.

## Live readiness

Real submissions and cancellations are disabled in this release. There is
no timed activation. A future release needs a separate manual decision and
an agreed daily loss limit. The delivery entry ceiling is INR 100,000 of
order value before charges. It does not set a maximum possible loss.
Confirm InvestRight order permissions and applicable API requirements first.
Validate actual order-status payloads, duplicate prevention, partial fills,
disconnects, rejected exits, reconciliation against holdings after a restart
and end-of-day handling in a broker-supported test environment.
An unresolved order freezes the local position for manual review. This
cannot close exchange exposure. Check open orders, filled quantities and
holdings directly with the broker before any further action. Keep the
reconciliation files intact.

## InvestRight one-minute capture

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
  data caches remain local. Run
  `python -m unittest -v test_investright` for offline regression checks.
