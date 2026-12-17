# InvestRight paper sessions

This release only supports simulated trading and quote recording. The dedicated
paper command replaces the date-specific paper_dec17.py download. Use one tracker
at a time in the existing virtual environment. No separate file download is needed.

## Run a session

1. Run `python stream_tracker.py --check` offline to test the symbol mapping,
   journal, paper fills, restart and loss halt.
2. On a regular trading day around 09:00 IST, run `python auth.py`.
3. Run `python -u stream_tracker.py --paper` ideally before 09:15 IST. Check for
   PAPER ONLY, successful subscriptions, increasing quote counts and zero errors.
   Keep the terminal and network active until the close sweep at 15:30 IST.
4. Review `logs/paper_YYYY-MM-DD/trades.csv` and `python backtest_ranked.py --coverage`.
   Use the closing rows' trade_pnl values for net rupees. The percentage is gross.
   The closing row already includes entry costs. Skip OPEN rows when summing P&L.

Each date starts with INR 100,000 of simulated capital, one long position,
up to INR 99,500 per slot, at most three entries and a two-stop halt.
If the first filled trade of the day is a TOP GAINER SURGE, the paper
strategy caps that trade's budget at INR 49,750. Apply the confirmation
rule below before rounding down to whole shares. Remaining risk can
further limit size. Unfilled signals do not count as trades. A restart
restores the count.
The INR 2,000 gross loss trigger can be exceeded by costs and price jumps.
The paper bot and replays assume INR 20 per filled order, plus the
project's existing estimates for taxes and exchange charges. The default
slippage is 0.05% per side. These estimates can differ from a contract note. Short, catalyst and staircase trades are off.
Running without arguments and using `--paper` both start the same paper
strategy. Older commands with `--paper --rising` still work. Upgrading
mid-session preserves the day's state and limits and marks a restored
older session as mixed. Exclude mixed days from forward comparisons.

The tracker waits two seconds into the next minute. It requires a price
received in the last minute and a reference close for at least 80% of
the mapped universe. Candidates need a new-minute quote no more than
five seconds old. When connected for the open, the tracker still checks
for uninterrupted minutes from 09:15. The simulator attempts
a close on the first quote from 15:29. Flag any interrupted session or
EOD_1530_FALLBACK price as unreliable. Same-day restart restores paper
positions and limits from state.json. Missed prices cannot be recovered.
The session ends at 15:30 and never starts another day automatically.

## Universe coverage and entries after a stop

The supplied map has 749 unique exchange IDs for the 750 watchlist names.
ZOMATO has no exact match in the available InvestRight NSE equity master.
Run `python stream_tracker.py --check` to see unresolved names. After login,
`python token_resolver.py` can refresh the mapping from InvestRight. It
keeps an existing ID when several series match and refuses to replace
the map with one that would drop an existing symbol. Stocks without a
usable reference price can still be recorded.

Paper TOP entries use a completed leaderboard snapshot. All ranked
candidates are considered subject to the existing one-position limit.
After a hard stop, the next entry needs at least 35% of the observed
stocks above their reference closes on the completed signal minute.
If the snapshot covers less than 80% of subscriptions, wait for a new
qualifying signal. The normal entry rules and two-stop halt still apply.
This runs automatically in `--paper`. There is no live order routing.

After the close, review `logs/paper_YYYY-MM-DD/gainers.csv`. It includes
every subscribed symbol and whether it was traded. Only positive moves
with a reference and an observed 15:29 quote receive a rank. The last
quote is an estimate of the close. This list includes less liquid stocks.

## Protecting a profitable day

The default paper strategy is `rising-confirmed-profit`. Once realized
net profit reaches 0.5% of starting capital (INR 500 on INR 100,000),
another entry requires at least half the observed stocks above their
reference closes. The check uses the completed signal or confirmation
minute with at least 80% coverage. A later signal can qualify if the
market recovers. The check uses current realized net, ignores open
profits and does not close positions or guarantee a profitable day.
The one-hour exit below now activates after a 0.5% rise instead of 1%.

After two consecutive recorded sessions, run `python compare_exits.py`
for `logs/profit.csv`. It compares the prior recovery rules with both
changes at 5 and 10 basis points of slippage per side. The terminal
shows profitable, losing and flat dates plus maximum drawdown at daily
closes. Flat includes no-trade dates. Use `profit_trades` to identify
those dates at 5 bps. Review `excluded`, `prior_session`, `closing_top10`,
`profit_top10_missed` and `profit_protected_skips`. The latter counts
alerts blocked by the new breadth check, not unique missed trades.
Replay ranks use only eligible names with at least
INR 1 crore observed turnover, positive gains and a final minute close.
Closing ranks are used only for evaluation. An entry can lose money even
when that stock finishes in the top five. The ranked command now uses
next-minute entries and the same replay exits. It skips days with
ambiguous fills. The archive cannot reproduce tick timing or exact live
breadth. Late starts and partial sessions need separate review.

### Matched replay from 2 November through 16 December 2026

We tested 30 sessions using the original 742-symbol watchlist. Ten
sessions came from the legacy archive and 20 from Yahoo research data.
3 November was excluded for an ambiguous fill. Seven newly mapped names
are outside this test. Each day starts with INR 100,000. Figures include
estimated costs at five basis points of slippage per side unless noted.

| Metric | Previous recovery rules | Current paper rules |
|---|---:|---:|
| Profitable / losing / flat sessions | 19 / 11 / 0 | 21 / 9 / 0 |
| Net INR | 34,813.83 | 37,753.37 |
| Maximum drawdown at daily closes, INR | 2,193 | 1,904 |
| Trades | 49 | 49 |
| Closing top-five names traded across sessions | 18 | 19 |
| Profitable sessions at 10 bps per side | 20 | 21 |
| Net INR at 10 bps per side | 32,154.78 | 35,499.47 |
| Maximum closing drawdown at 10 bps per side, INR | 3,770 | 2,031 |

At 5 bps, 19 and 25 November changed from losses to gains. Four dates
improved, three worsened and 23 were unchanged. At 10 bps, 19 November
still lost money. Both changes were selected after exploring ten variants
on these same dates. This is an in-sample result. Check the rules on
fresh, uninterrupted InvestRight paper sessions before drawing conclusions.

### Earlier post-stop comparison

Run `python compare_exits.py --recovery` for `logs/recovery.csv` with
the earlier 1% peak threshold. The following table uses the same dates.

| Metric | Previous | With recovery check |
|---|---:|---:|
| Net INR | 31,523 | 34,814 |
| Net INR at 10 bps per side | 30,008 | 32,155 |
| Trades | 51 | 49 |
| Profitable sessions | 19 | 19 |
| Sessions with consecutive stops | 6 | 3 |
| Maximum drawdown at daily closes, INR | 3,433 | 2,193 |
| Closing top-five names traded across sessions | 19 | 18 |

Only 20 November, 2 December and 16 December changed at 5 bps. All
three still lost money. At 10 bps the closing drawdown rose slightly
from INR 3,768 to 3,770. Stopping for the entire day after the first
loss reduced simulated net to INR 16,855. Broadening entries to the
top ten also reduced net. These are exploratory comparisons of several
rules using reused dates. Use fresh InvestRight sessions for validation.
The older studies below used earlier fee assumptions.

## Starting paper trading late

Run the same `python -u stream_tracker.py --paper` command. If the first
market quote arrives after 09:15:15 IST, the tracker automatically uses
recent consecutive InvestRight bars. A partial first minute establishes
the volume baseline. Each setup still needs a qualifying trigger and a
separate confirmation in the immediately following minute.

| Setup | Completed consecutive minutes through trigger | Trigger cutoff IST |
|---|---:|---|
| TOP including rising gainers | 6 | Through 13:30 |
| VOL gradual climbers | 11 | Before 12:30 |
| WASH afternoon reversal | 15 | Through 14:25 |

A 10:14 start with no stored bars can use 10:15–10:20 for a TOP signal,
10:21 for confirmation and a fresh 10:22 quote for a possible entry.
The heartbeat's TOP history count shows symbols with the six completed
bars and a reference close. It does not count buy signals. Gaps require
a fresh continuous window. Restarting preserves saved trades and limits.

The official previous close remains the reference for day gains. If the
09:15 candle is absent, the first complete observed candle supplies the
starting price for momentum. The opening gap filter cannot be evaluated
and no opening gap trade is recreated. Only observed prices, volume and
ranks contribute to intraday indicators. A late session can differ from
a full-day replay. Track late fills separately when reviewing results.
Trading hours, liquidity checks, coverage requirements, exit rules and
position limits still apply. Recording continues after entry cutoffs.

## Protecting gains after an hour

Paper mode automatically applies this exit to TOP (including rising entries)
and GRADUAL CLIMBER (VOL). The clock starts at the entry minute. From
60 minutes onward, if the highest observed price was at least 0.5% above
the simulated entry but below 2%, exit on a quote at or below entry plus
0.35%. The journal labels this exit `STALL_60M`. Existing protections
handle peaks of 2% or more. GAP and WASH keep their own rules.

For a 10:00 entry at INR 100 and a high of INR 100.60, the threshold is
INR 100.35 from 11:00 onward. If the first available quote is INR 99.80,
the simulator uses INR 99.80 before exit slippage. A loss is possible.
A quote through the hard stop still counts toward the daily stop limit.

Use `python compare_exits.py --retention` for the older exit comparison.
It reads the local InvestRight archive and writes `logs/retention.csv`.
Compare `confirmed` (previous exits) with `retention` (1% peak rule).
The replay uses peaks from earlier one-minute bars and next-minute entries.
Paper trading sees individual quotes, so timing and prices can differ.
At 5 bps per side, `peak_1pct` counts trades reaching +1% before the exit
bar, `loss_after_1pct` counts those closing at a net loss and `stall_exits`
counts the new exits. Check the excluded column before comparing totals.

### Exploratory exit study through 16 December 2026

These simulated INR results use the same 28 sessions, fixed INR 100,000
and cost model as the confirmation study below. We compared multiple
exit rules on the same history. The immediate +1% trigger reduced net
by INR 9,292. The delayed exit changed three trades on only two dates.

| Metric at 5 bps per side unless specified | Previous | With 60-minute exit |
|---|---:|---:|
| Net | 30,886 | 32,256 |
| Net at 10 bps per side | 27,377 | 28,812 |
| Profitable days | 18/28 | 19/28 |
| Trades | 48 | 48 |
| Losses after a 1% peak | 4/28 | 2/28 |
| Maximum drawdown at daily closes | 4,117 | 3,731 |

On 13 November the daily net rose from −970.85 to +151.37. On 9 December
it rose from −1,214.59 to −967.25. The second day still had a loss.
Including 4 and 30 November, both usable for this exit comparison, gives
30 paired sessions and net INR 27,744 versus 29,114. A missing or ambiguous
fill on 3 November still excludes that date. These small, reused samples
need validation on new InvestRight paper sessions.

## Breakout confirmation and sizing

Rising entries and these checks run automatically. For TOP and GRADUAL
CLIMBER (VOL), the very next one-minute candle must close above its own
open and at or above the breakout close. Skip a missing confirmation.
If its high minus low exceeds twice the 14-bar average true range at the
breakout, halve the remaining trade budget. For example, the first TOP
can then use at most INR 24,875. GAP and WASH entries and exits are unchanged.

To repeat the previous study, run `python compare_exits.py --confirmation`.
It reads the local InvestRight archive and writes `logs/confirmation.csv`.
Compare `rising` with `confirmed` (both before the 60-minute exit) at 5 and
10 basis points of slippage per side. Trade counts, early stop counts and
their combined net INR use 5 bps. Early stops include stop-loss exits in
the entry minute and the next four minutes. Review excluded dates separately.

### Exploratory comparison on 16 December 2026

The replay used the same 28 paired sessions from 2 November through
16 December as the first TOP experiment below. Nine came from the legacy
archive and 19 from Yahoo research data. All amounts are simulated INR
after costs using fixed INR 100,000 capital. Figures use 5 bps per side
unless specified.

| Metric | Previous rising rules | Current paper rules |
|---|---:|---:|
| Net | 27,405 | 30,886 |
| Net at 10 bps per side | 23,742 | 27,377 |
| Profitable days | 18/28 | 18/28 |
| Trades | 51 | 48 |
| Early stops | 15 | 14 |
| Net on early stops | −12,801 | −10,345 |
| Maximum drawdown at daily closes | 3,871 | 4,117 |

Early stops still affected about 29% of trades. Losses on those trades
fell, while drawdown increased. We selected these rules after testing
several alternatives on the same dates. Evaluate them on fresh paper
sessions before drawing conclusions about future performance.

## Early entries on weak days

The additional rule applies to the **first trade only**. The bot ranks
positive day gains among stocks with at least INR 1 crore of observed
turnover. It uses the existing TOP breakout checks, including at least
2x relative volume, INR 2 crore of turnover, trend and opening-range checks.
The earlier candidate must also meet all of these conditions.

* At the breakout close, rank 6–15 with an improvement of at least five
  places since the close five minutes earlier. Require a known prior rank.
* The next minute closes at or above the breakout close and still ranks
  6–15. No observed top-five close earlier that day or through confirmation.
* At confirmation, 20% to under 50% of tracked stocks with a reference
  price and completed candle are above their prior close. The paper feed
  requires coverage of at least 80% of the mapped universe at all three
  snapshots. Existing quote and risk checks still apply.

The earlier TOP entry shares the single slot, INR 49,750 first TOP cap
and dynamic exits. It can displace a later opportunity. The normal top-five
route remains available. For an early fill, look for [RISING] in the console
and `logs/paper_YYYY-MM-DD/rising_entries.csv` alongside the normal journal.
This extra file is created on the first early fill.

Use `python compare_exits.py --rising` to replay the earlier study without
the new confirmation checks.
The paired daily totals in `logs/rising.csv` compare half_first_top against
rising at 5 and 10 basis points of slippage per side. Dates with uncertain
fills in either variant are excluded from both. The replay uses minute
bars and the eligible historical universe. It cannot reconstruct socket
timing, the feed coverage gate or real execution.

### Exploratory comparison on 16 December 2026

The same 28 dates and cost model as the first TOP study below were used.
Three alternatives were tested. Admitting rising stocks across all eligible
market conditions returned INR 26,774. Restricting them to 10:15 onward
left the baseline unchanged. The weak-market version had these results.

| Simulated portfolio | Baseline | With rising entries |
|---|---:|---:|
| Net at 5 bps per side | 24,871 | 27,405 |
| Net at 10 bps per side | 21,301 | 23,742 |
| Profitable sessions at 5 bps | 16/28 | 18/28 |
| Largest closing drawdown at 5 bps | 5,465 | 3,871 |
| Worst day at 5 bps | −1,643 | −1,643 |

Only three sessions changed. The amounts below include all trades that day.

| Date | Earlier entry, IST | First observed top-five close bar, IST | Baseline net INR | Rising net INR |
|---|---|---|---:|---:|
| 13 Nov | ONESOURCE 09:44 | None | −970.85 | −815.30 |
| 16 Nov | VIJAYA 09:44 | 10:08 | −540.51 | 897.10 |
| 10 Dec | MIDHANI 09:41 | 09:42 | −548.58 | 392.29 |

The ONESOURCE trade itself lost INR 537.02. Later trades account for
the smaller daily loss. Top-five timestamps are minute labels from the
study watchlist and are only used to evaluate outcomes. The two earlier
dates use the legacy archive and the December date uses Yahoo research
data. This is a small, reused sample. Paper trading on new dates is needed
to judge whether the improvement persists.

## Compare sizing and exits offline

For the earlier sizing and exit study run `python compare_exits.py --exits`.
This reads only the local InvestRight archive and writes `logs/exits.csv`.
Review prior_session for missing dates and excluded for incomplete trades.
An entire missing session cannot be inferred from this archive. Rankings
depend on available symbols. The tool requires the previous 30 closing
minutes, uses next-minute entries and compares dynamic exits against two
five-minute weakness exits at two slippage assumptions. Compare the
`dynamic` columns (original sizing) with `half_first_top` (first TOP
sizing only). They use the same exit rules. The optional
`--complete-only` changes the universe with hindsight and writes
`logs/complete_exits.csv`. The standard ranked backtest uses the new entry
rules but retains its original fill assumptions. Use the paired comparison
for next-minute fills.

Raw Yahoo research data stays outside the application.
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
