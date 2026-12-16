"""Offline long-only replay. Reads the local InvestRight archive and never downloads data."""
import argparse
import csv
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import backtest_ranked as ranked
from historical_loader import load_hdfc_backtest_data
from paper_trader import first_top_budget

OPEN = datetime(2000, 1, 1, 9, 15)
CLOCK = [(OPEN + timedelta(minutes=i)).strftime("%H:%M:00") for i in range(375)]
INDEX = {t: i for i, t in enumerate(CLOCK)}
RULES = ("rising", "confirmed")
EXIT_STUDY = ("dynamic", "half_first_top", "top5m", "all5m")


def simulate_exit(bars, start, entry, qty, atr, room, rule, top, slip):
    """Apply prior peaks only. A stop takes precedence over an intrabar target."""
    gap = -100 < atr < 0
    wash = -200 < atr <= -100
    stop_pct = abs(atr) if gap else abs(atr) - 100 if wash else min(max(1.5 * atr, .90), 2)
    trail = min(max(1.2 * atr, 2), 2.5)
    peak = entry
    for i in range(start, 375):
        bar = bars[i]
        if bar is None:
            return None
        held = i - start
        low, high, op = bar["low"], bar["high"], bar["open"]
        stops = [(entry * (1 - stop_pct / 100), "SL"), (entry - room / qty, "MAX_LOSS")]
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
        else:
            if gain >= 2:
                stops.append((entry * 1.0035, "BE"))
            if held >= 60 and gain >= 2:
                lock = max(1.2, .75 * gain if gain >= 2.5 else 0)
                stops.append((entry * (1 + lock / 100), "decay"))
            if gain >= 4:
                stops.append((peak * (.988 if gain >= 6 else 1 - trail / 100), "trail"))
        stop, why = max(stops, key=lambda pair: pair[0])
        if op <= stop:
            price = op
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
        if not low <= price <= high or high == low or not bar["volume"]:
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
        entry = bar["open"] * (1 + self.slip)
        if self.rule in ("half_first_top", "rising", "confirmed"):
            slot = first_top_budget(slot, alert.direction, prior_entries)
        qty = int(slot // entry)
        if qty < 1:
            return None
        outcome = simulate_exit(bars, start, entry, qty, atr, room, self.rule,
                                alert.direction == "TOP GAINER SURGE", self.slip)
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
            fee = trade["buy_price"] * trade["qty"] * ranked.HDFC_ALL_IN_COST_RATE
            stops.append(trade["pnl"] - fee)
    return len(stops), round(sum(stops), 2)


def compare_day(previous, current, date, complete_only=False, *, rules=RULES, audit=None):
    history, rows = {}, {}
    for symbol, today in current.items():
        prior = previous.get(symbol, [])
        if not prior or not all(prior[-30:]) or not sum(b["volume"] for b in prior[-30:]):
            continue
        if complete_only and not all(today):
            continue
        rows[symbol] = today
        history[symbol] = [b for b in prior if b][-200:] + [b for b in today if b]
    if not history:
        return {}, "No symbols with a usable prior close"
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
    if audit is not None:
        audit.update(details)
    return scores, ""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--complete-only", action="store_true", help="Retrospective full-day universe diagnostic")
    study = parser.add_mutually_exclusive_group()
    study.add_argument("--rising", action="store_true", help="Historical comparison of the original rising rule")
    study.add_argument("--exits", action="store_true", help="Historical comparison of alternative exits")
    args = parser.parse_args()
    rules = ("half_first_top", "rising") if args.rising else EXIT_STUDY if args.exits else RULES
    if ranked.ENABLE_SHORT_ORL or ranked.ENABLE_TOP_LOSER or ranked.ENABLE_VREV_THRUST:
        raise SystemExit("Comparison supports the default long-only strategy.")
    archive = load_hdfc_backtest_data()
    days = defaultdict(dict)
    for symbol, candles in archive.items():
        for bar in candles:
            date, clock = bar["timestamp"].split()
            if clock in INDEX:
                if symbol not in days[date]:
                    days[date][symbol] = [None] * 375
                days[date][symbol][INDEX[clock]] = bar
    dates = sorted(days)
    if len(dates) < 2:
        raise SystemExit("Record at least two sessions first.")
    prefix = "complete_" if args.complete_only else ""
    name = "rising.csv" if args.rising else "exits.csv" if args.exits else "confirmation.csv"
    output = Path(__file__).parent / "logs" / (prefix + name)
    output.parent.mkdir(exist_ok=True)
    totals = defaultdict(float)
    count = 0
    with output.open("w", newline="", encoding="utf-8") as file:
        labels = [f"{r}_{b}bps" for b in (5, 10) for r in rules]
        audit_labels = [r + suffix for r in rules for suffix in ("_trades", "_early_stops", "_early_stop_net")]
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
                    totals[label] += value
    print(f"{count} matched dates | {output}")
    for label, value in totals.items():
        print(f"{label:18} INR {value:+,.2f}")


if __name__ == "__main__":
    main()
