"""Completed-minute leaderboard for the first-trade paper strategy."""
from collections import defaultdict
from datetime import datetime, timedelta
from typing import NamedTuple


class RisingSignal(NamedTuple):
    previous: int
    trigger: int
    confirmation: int
    breadth: float


def rising_signal(symbol, trigger, confirmation, ranks, first_top, breadth, prior_entries):
    """Allow rising 6..15 leaders (20-50% breadth) or confirmed 1..5 top-five continuation (>=20% breadth)."""
    if prior_entries or breadth is None or breadth < 0.20:
        return None
    start = datetime.fromisoformat(trigger)
    conf_dt = datetime.fromisoformat(confirmation)
    if conf_dt != start + timedelta(minutes=1):
        return None
    earlier = (start - timedelta(minutes=5)).isoformat(sep=" ")
    previous = ranks.get(earlier, {}).get(symbol)
    rank = ranks.get(trigger, {}).get(symbol)
    confirmed = ranks.get(confirmation, {}).get(symbol)
    if previous is None or rank is None or confirmed is None:
        return None
    if 0.20 <= breadth < 0.50:
        first = first_top.get(symbol)
        if (first is None or datetime.fromisoformat(first) > conf_dt) and 6 <= rank <= 15 and 6 <= confirmed <= 15 and previous - rank >= 5:
            return RisingSignal(previous, rank, confirmed, breadth)
    if 1 <= rank <= 5 and 1 <= confirmed <= 5:
        return RisingSignal(previous, rank, confirmed, breadth)
    return None


class ClosedLeaderboard:
    """One session. Finalize snapshots only after sweeping all symbols for the minute."""
    def __init__(self, symbols, minimum_coverage=0.80):
        self.order = {s: i for i, s in enumerate(symbols)}
        self.minimum = len(self.order) * minimum_coverage
        self.pending = defaultdict(dict)
        self.ranks = {}
        self.first_top = {}
        self.breadth = {}
        self.last = ""
        self._cov_skipped = 0
        self._cov_in_drop = False

    def add(self, stamp, symbol, close, prior, turnover):
        if stamp <= self.last or prior <= 0 or close <= 0 or symbol not in self.order:
            return
        gain = (close - prior) / prior * 100
        self.pending[stamp][symbol] = (gain, turnover)

    def finalize(self, stamp):
        if stamp <= self.last:
            return
        for minute in sorted(t for t in self.pending if t <= stamp):
            values = self.pending.pop(minute)
            leaders = [s for s, (gain, turnover) in values.items() if gain > 0 and turnover >= 10_000_000]
            leaders.sort(key=lambda s: (-values[s][0], self.order[s]))
            for s in leaders[:5]:
                self.first_top.setdefault(s, minute)
            if len(values) >= self.minimum:
                self.ranks[minute] = {s: i for i, s in enumerate(leaders, 1)}
                self.breadth[minute] = sum(gain > 0 for gain, _ in values.values()) / len(values)
                if self._cov_in_drop and len(self.order) >= 50:
                    print(f"\n[+] [LEADERBOARD] Coverage recovered at {minute}: {len(values)}/{len(self.order)} symbols (skipped {self._cov_skipped} min).", flush=True)
                self._cov_in_drop = False
                self._cov_skipped = 0
            else:
                self._cov_skipped += 1
                if len(self.order) >= 50 and (not self._cov_in_drop or self._cov_skipped % 5 == 0):
                    print(f"\n[!] [LEADERBOARD] Low coverage at {minute}: {len(values)}/{len(self.order)} (<{self.minimum:.1f} min); rank snapshot skipped (#{self._cov_skipped}).", flush=True)
                self._cov_in_drop = True
        self.last = stamp

    def signal(self, symbol, trigger, confirmation, prior_entries):
        return rising_signal(symbol, trigger, confirmation, self.ranks, self.first_top,
                             self.breadth.get(confirmation), prior_entries)
