"""Offline long-only replay. Reads the local InvestRight archive and never downloads data."""
import argparse
import csv
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import backtest_ranked as ranked
from historical_loader import load_hdfc_backtest_data
from paper_trader import first_top_budget, stalled_breakout_floor, STALL_PEAK_FRACTION

OPEN = datetime(2000, 1, 1, 9, 15)
CLOCK = [(OPEN + timedelta(minutes=i)).strftime("%H:%M:00") for i in range(375)]
INDEX = {t: i for i, t in enumerate(CLOCK)}
RULES = ("recovery", "profit")
EXIT_STUDY = ("dynamic", "half_first_top", "top5m", "all5m")


def simulate_exit(bars, start, entry, qty, atr, room, rule, top, slip, decay_bars=60):
    """Apply prior peaks only. A stop takes precedence over an intrabar target."""
    gap = -100 < atr < 0
    wash = -200 < atr <= -100
    htf = -400 < atr <= -300
    stop_pct = abs(atr) if gap else abs(atr) - 100 if wash else abs(atr) - 300 if htf else min(max(1.2 * atr, .75), 1.5)
    trail = min(max(1.2 * atr, 1.5), 2.0)
    peak = entry
    for i in range(start, 375):
        bar = bars[i]
        if bar is None:
            return None
        held = i - start
        low, high, op = bar["low"], bar["high"], bar["open"]
        hard_stop = entry * (1 - stop_pct / 100)
        daily_stop = entry - room / qty
        stops = [(hard_stop, "SL"), (daily_stop, "MAX_LOSS")]
        gain = 100 * (peak / entry - 1)
        target = 7.5
        if gap:
            target = float("inf")
            if gain >= 2:
                stops.append((entry * 1.0035, "gap_be"))
            if gain >= 3.5:
                stops.append((peak * (.988 if gain >= 6 else .982), "gap_trail"))
        elif wash:
            target = 5
            if gain >= 1.5:
                stops.append((entry * 1.003, "wash_be"))
            if held >= 35 and gain >= 1.2:
                stops.append((entry * 1.007, "wash_decay"))
            if gain >= 2.5:
                stops.append((peak * .988, "wash_trail"))
        elif htf:
            target = float("inf")
            if gain >= ranked.HTF_TRAIL_ACTIVATE_PCT:
                eff_ht = ranked.HTF_PROG_TRAIL_DROP_PCT if gain >= ranked.HTF_PROG_TRAIL_ACTIVATE_PCT else ranked.HTF_TRAIL_DROP_PCT
                stops.append((peak * (1 - eff_ht / 100), "htf_trail"))
        else:
            if gain < 0.30:
                stops.append((entry * 0.995, "SL"))
            if rule in ("retention", "recovery", "profit"):
                threshold = STALL_PEAK_FRACTION if rule == "profit" else .01
                floor = stalled_breakout_floor(entry, peak, held, peak_fraction=threshold)
                if floor:
                    stops.append((floor, "STALL_60M"))
            if ranked.BREAKEVEN_ACTIVATE_PCT and gain >= ranked.BREAKEVEN_ACTIVATE_PCT:
                stops.append((entry * 1.0035, "BE"))
            if decay_bars and held >= decay_bars and gain >= ranked.DECAY_ROI_1_PEAK_PCT:
                lock = max(ranked.DECAY_ROI_1_LOCK_PCT, ranked.DECAY_ROI_1_PEAK_FRAC * gain)
                stops.append((entry * (1 + lock / 100), "decay"))
            if gain >= 4:
                stops.append((peak * (.988 if gain >= 6 else 1 - trail / 100), "trail"))
        stop, why = max(stops, key=lambda pair: pair[0])
        if op <= stop:
            price = op
            # A gap through the hard stop still counts toward the daily halt.
            if why == "STALL_60M":
                if op <= hard_stop:
                    why = "SL"
                elif op <= daily_stop:
                    why = "MAX_LOSS"
        elif i == 374:
            price, why = op, "EOD"
        elif held == 5 and (rule == "all5m" or (rule == "top5m" and top)) and bars[i-1]["close"] < entry:
            price, why = op, "WEAK5"
        elif gap and held == 25 and gain < 1.5:
            price, why = op, "gap_timer"
        elif low <= stop:
            price = stop
        elif high >= entry * (1 + target / 100):
            price, why = max(op, entry * (1 + target / 100)), "target"
        else:
            peak = max(peak, high)
            continue
        if not low <= price <= high or (high == low and not (htf and why == "EOD")) or not bar["volume"]:
            return None
        return i, price * (1 - slip), peak, why
    return None


class Replay:
    def __init__(self, rows, rule, bps):
        self.rows = rows
        self.rule = rule
        self.slip = bps / 10000
        self.problem = ""

    def simulate(self, alert, stamp, slot, atr, room, *, prior_entries):
        bars = self.rows[alert.symbol]
        start = INDEX[stamp[11:19]] + 1
        if start >= 374 or not all(bars[:start + 1]):
            return None
        bar = bars[start]
        if not 0 < bar["open"] <= ranked.MAX_ENTRY_PRICE:
            return None
        if alert.direction == "HIGH TIGHT FLAG" and (not bar["volume"] or bar["low"] == bar["high"]):
            return None
        entry = bar["open"] * (1 + self.slip)
        if self.rule in ("half_first_top", "rising", "confirmed", "retention", "recovery", "profit"):
            slot = first_top_budget(slot, alert.direction, prior_entries)
        qty = int(slot // entry)
        if qty < 1:
            return None
        b_slope15 = float(getattr(alert, "breadth_slope15", 0.0) or 0.0)
        decay_bars = (
            ranked.DECAY_ROI_1_FADE_BARS
            if (ranked.DECAY_ROI_1_FADE_BARS and b_slope15 < ranked.DECAY_ROI_1_FADE_SLOPE)
            else ranked.DECAY_ROI_1_BARS
        )
        outcome = simulate_exit(bars, start, entry, qty, atr, room, self.rule,
                                alert.direction == "TOP GAINER SURGE", self.slip, decay_bars=decay_bars)
        if not outcome or not bar["volume"] or bar["low"] == bar["high"]:
            self.problem = f"{alert.symbol} at {stamp} has missing or ambiguous fills"
            return None
        end, price, peak, reason = outcome
        return bar["timestamp"], entry, qty, bars[end]["timestamp"], price, peak, reason


def early_stop_stats(trades):
    """Count stop losses on the entry bar or four following minute bars."""
    stops = []
    for trade in trades:
        if trade["reason"] != "SL":
            continue
        elapsed = datetime.fromisoformat(trade["exit_ts"]) - datetime.fromisoformat(trade["buy_ts"])
        if timedelta(0) <= elapsed < timedelta(minutes=5):
            fee = trade["fee"]
            stops.append(trade["pnl"] - fee)
    return len(stops), round(sum(stops), 2)


def retention_stats(trades):
    """Count peaks known before the exit bar, and losses after a 1% rise."""
    reached = [t for t in trades if t["peak_price"] >= t["buy_price"] * 1.01]
    losses = [t for t in reached if t["pnl"] < t["fee"]]
    return len(reached), len(losses), sum(t["reason"] == "STALL_60M" for t in trades)


def prepare_session(previous, current, complete_only=False):
    history, rows = {}, {}
    for symbol, today in current.items():
        prior = previous.get(symbol, [])
        if not prior or not all(prior[-30:]) or not sum(b["volume"] for b in prior[-30:]):
            continue
        if complete_only and not all(today):
            continue
        rows[symbol] = today
        history[symbol] = [b for b in prior if b][-200:] + [b for b in today if b]
    # A late-only capture has no open-to-entry path in this full-session model.
    if not any(bars[0] for bars in rows.values()):
        return {}, {}
    return history, rows


def compare_day(previous, current, date, complete_only=False, *, rules=RULES, audit=None):
    history, rows = prepare_session(previous, current, complete_only)
    if not history:
        return {}, "No usable prior close or opening bars"
    scores = {}
    details = {}
    for bps in (5, 10):
        for rule in rules:
            replay = Replay(rows, rule, bps)
            result = ranked.run_ranked_backtest(history, date, verbose=False, replay=replay)
            if replay.problem:
                return {}, replay.problem
            scores[f"{rule}_{bps}bps"] = round(result["pnl"] - result["fees"], 2)
            if audit is not None and bps == 5:
                details[rule + "_trades"] = len(result["trades"])
                stops, net = early_stop_stats(result["trades"])
                details[rule + "_early_stops"] = stops
                details[rule + "_early_stop_net"] = net
                reached, reversed_count, exits = retention_stats(result["trades"])
                details[rule + "_peak_1pct"] = reached
                details[rule + "_loss_after_1pct"] = reversed_count
                details[rule + "_stall_exits"] = exits
                trades = result["trades"]
                details[rule + "_repeat_stop"] = int(any(
                    a["reason"] == b["reason"] == "SL" for a, b in zip(trades, trades[1:])
                ))
                details[rule + "_breadth_skips"] = result["recovery_skips"]
                details[rule + "_protected_skips"] = result["profit_skips"]
                bought = {t["symbol"] for t in trades}
                leaders = result["leaders"]
                details["closing_top10"] = " ".join(leaders)
                details[rule + "_top5_bought"] = len(bought.intersection(leaders[:5]))
                details[rule + "_top10_missed"] = " ".join(s for s in leaders if s not in bought)
    if audit is not None:
        audit.update(details)
    return scores, ""


def split_days(archive):
    days = defaultdict(dict)
    for symbol, candles in archive.items():
        for bar in candles:
            date, clock = bar["timestamp"].split()
            if clock in INDEX:
                if symbol not in days[date]:
                    days[date][symbol] = [None] * 375
                days[date][symbol][INDEX[clock]] = bar
    return days


def daily_summary(scores):
    """Summarize matched daily net results, including flat sessions in the denominator."""
    total = peak = drawdown = 0.0
    for net in scores:
        total += net
        peak = max(peak, total)
        drawdown = max(drawdown, peak - total)
    return (sum(x > 0 for x in scores), sum(x < 0 for x in scores),
            scores.count(0), round(total, 2), round(drawdown, 2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--complete-only", action="store_true", help="Retrospective full-day universe diagnostic")
    study = parser.add_mutually_exclusive_group()
    study.add_argument("--recovery", action="store_true", help="Historical comparison of post-stop breadth")
    study.add_argument("--retention", action="store_true", help="Compare the previous exit rules")
    study.add_argument("--confirmation", action="store_true", help="Historical comparison of breakout confirmation")
    study.add_argument("--rising", action="store_true", help="Historical comparison of the original rising rule")
    study.add_argument("--exits", action="store_true", help="Historical comparison of alternative exits")
    args = parser.parse_args()
    if args.rising:
        rules, name = ("half_first_top", "rising"), "rising.csv"
    elif args.exits:
        rules, name = EXIT_STUDY, "exits.csv"
    elif args.confirmation:
        rules, name = ("rising", "confirmed"), "confirmation.csv"
    elif args.retention:
        rules, name = ("confirmed", "retention"), "retention.csv"
    elif args.recovery:
        rules, name = ("retention", "recovery"), "recovery.csv"
    else:
        rules, name = RULES, "profit.csv"
    if ranked.ENABLE_SHORT_ORL or ranked.ENABLE_TOP_LOSER or ranked.ENABLE_VREV_THRUST:
        raise SystemExit("Comparison supports the default long-only strategy.")
    archive = load_hdfc_backtest_data()
    days = split_days(archive)
    dates = sorted(days)
    if len(dates) < 2:
        raise SystemExit("Record at least two sessions first.")
    prefix = "complete_" if args.complete_only else ""
    output = Path(__file__).parent / "logs" / (prefix + name)
    output.parent.mkdir(exist_ok=True)
    daily = defaultdict(list)
    count = 0
    with output.open("w", newline="", encoding="utf-8") as file:
        labels = [f"{r}_{b}bps" for b in (5, 10) for r in rules]
        suffixes = ("_trades", "_early_stops", "_early_stop_net", "_peak_1pct", "_loss_after_1pct", "_stall_exits")
        suffixes += ("_repeat_stop", "_breadth_skips", "_protected_skips", "_top5_bought", "_top10_missed")
        audit_labels = ["closing_top10"] + [r + suffix for r in rules for suffix in suffixes]
        writer = csv.DictWriter(file, fieldnames=["date", "prior_session", "excluded"] + labels + audit_labels)
        writer.writeheader()
        for prior, date in zip(dates, dates[1:]):
            audit = {}
            scores, issue = compare_day(days[prior], days[date], date, args.complete_only, rules=rules, audit=audit)
            print(date, issue or scores, flush=True)
            writer.writerow(dict(date=date, prior_session=prior, excluded=issue, **scores, **audit))
            if not issue:
                count += 1
                for label, value in scores.items():
                    daily[label].append(value)
    print(f"{count} matched dates | {output}")
    for label, scores in daily.items():
        wins, losses, flat, net, drawdown = daily_summary(scores)
        print(f"{label:18} INR {net:+,.2f} | {wins} profitable, {losses} losing, {flat} flat "
              f"| max closing drawdown INR {drawdown:,.2f}")


if __name__ == "__main__":
    main()
