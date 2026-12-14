"""Early-window launch scalper for the pump.fun 6h paper replay.

How the harness talks to this bot (agent-fun/replay/v2): one hello
message up front (capital, caps, fees, latency), then a stream of
batches, one per slot. Each batch carries that slot's chain events,
fresh marks for coins we hold or have orders on, and the fills that
landed. The bot answers every batch with a list of orders; an order
decided in slot N fills in slot N+2, so entries have to be decided
while a launch is still young.

The trading idea: a pump.fun launch is decided in its first few
slots. This bot buys only inside that opening window, and only when
the opening tape reads as one creator putting real money into their
own coin -- a solid creator buy in the creation slot, almost nobody
else in yet, no creator sell, enough real reserves behind the
curve, and a price that has not already run away from the create
price. Every position is then cut fast: take-profit, stop-loss, an
immediate exit if the creator sells, or a short time stop.

Two safeguards wrap the core trade. Buy orders carry a slippage cap
so a launch that moved during the two-slot latency is skipped
instead of chased, while sells are uncapped so exits always land.
And a pacing ladder watches the completed round-trip count against
the clock: if trips fall behind the pace the 20-coin guardrail
needs, the entry filter relaxes in steps, ending in an emergency
step that takes nearly any liquid coin at minimum size. New entries
also stop entirely if equity draws down past a brake level.

Everything is deterministic: no wall clock, no randomness, and any
loop whose order can change the emitted orders is sorted or follows
event order, so two runs of the same batch stream produce identical
order streams.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_VENDOR_DIR = os.path.join(_HERE, "vendor")
if _VENDOR_DIR not in sys.path:
    sys.path.insert(0, _VENDOR_DIR)
import makefun_bot  # noqa: E402  (vendored kit SDK, unchanged)

# ---------------------------------------------------------------------------
# Tunable configuration. Lamport amounts are integers; fractions are floats.
# ---------------------------------------------------------------------------
CONFIG = {
    # --- strict launch filter (ladder tier 0) ---
    "age_limit": 4,               # buy only within this many slots of creation
    "creator_buy_low": 500_000_000,
    "creator_buy_high": 2_000_000_000,
    "others_limit": 2,            # non-creator buyers tolerated before entry
    "price_ratio_low": 1.0,       # spot / create price must sit inside
    "price_ratio_high": 1.45,
    "reserves_floor": 1_250_000_000,
    # --- order sizing ---
    "wanted_ticket": 100_000_000,  # clipped by the harness 1% cap
    "ticket_minimum": 10_300_000,  # never send a buy smaller than this
    "small_creator_edge": 1_000_000_000,
    "small_creator_share": 1.0,    # ticket share when creator bought < edge
    # 1.0 (full size), not the precedents' 0.7-0.8 shrink: on dev data
    # full sizing of sub-1-SOL-creator launches improves the 00:50-06:50Z
    # early-hours window monotonically (share 0.7 -> 0.8 -> 0.9 -> 1.0
    # all step up), the 4-window sum, and the 24h grade.
    # --- exits ---
    "profit_take": 0.25,
    "loss_stop": -0.15,
    "hold_limit": 4,               # slots from fill to forced exit
    "buy_slip_bps": 550,
    "sell_slip_bps": 10_000,       # exits must land: uncapped
    # --- pacing ladder: aim for one finished trip per pace_slots ---
    # 4200: fewer, better launches. Pace 4000-4300 is a plateau on the
    # early-hours window; 4200 had the best 24h grade (-0.0005 SOL),
    # sum, and worst window of the plateau, and still counts 21-24
    # coins per window at a quarter of the dev launch rate.
    "pace_slots": 4200,
    "tier1_deficit": 1,
    "tier2_deficit": 3,
    "tier3_deficit": 6,
    # tier 1: wider launch window, small fixed ticket
    "t1_creator_high": 4_000_000_000,
    "t1_others_limit": 8,
    "t1_price_ratio_high": 3.0,
    "t1_age_limit": 20,
    "t1_ticket": 12_000_000,
    # tier 2: wider still
    "t2_creator_high": 6_000_000_000,
    "t2_others_limit": 20,
    "t2_price_ratio_high": 6.0,
    "t2_age_limit": 120,
    "t2_ticket": 11_000_000,
    # tier 3 (emergency): guardrail compliance beats trade quality
    "t3_others_limit": 1000,
    "t3_price_ratio_low": 0.05,
    "t3_price_ratio_high": 50.0,
    "t3_age_limit": 5000,
    "t3_ticket": 11_000_000,
    "t3_reserves_floor": 500_000_000,
    "t3_unknown_floor": 1_030_000_000,  # coins first seen mid-flight
    # --- risk brake ---
    "brake_drawdown": 0.10,
}

_TX_FEE = 105_000        # base + priority fee per transaction, lamports
_FEE_KEEP_BPS = 9_875    # what survives the 95+30 bps curve fees, per 10k


def _spot(curve):
    """Quote-per-token from virtual reserves; 0.0 when unusable."""
    if curve is None or curve.virtual_token_reserves <= 0:
        return 0.0
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def _exit_value(token_amount, curve):
    """Net lamports a full sell would return right now, fees included."""
    if curve is None or token_amount <= 0 or curve.virtual_token_reserves <= 0:
        return 0
    gross = (token_amount * curve.virtual_quote_reserves
             // (curve.virtual_token_reserves + token_amount))
    if gross > curve.real_quote_reserves:
        gross = curve.real_quote_reserves
    return gross * _FEE_KEEP_BPS // 10_000 - _TX_FEE


class _Launch:
    """Tape summary for one coin, built up event by event."""

    __slots__ = ("born_slot", "born_price", "creator", "creator_in",
                 "others", "creator_out")

    def __init__(self, slot, price, creator):
        self.born_slot = slot
        self.born_price = price
        self.creator = creator
        self.creator_in = 0        # creator buy inside the creation slot
        self.others = set()        # distinct non-creator buyers seen
        self.creator_out = False   # creator has sold at least once


class Scalper:
    """Deterministic launch scalper, driven one batch at a time."""

    def __init__(self, overrides=None):
        cfg = dict(CONFIG)
        if overrides:
            cfg.update(overrides)
        self.cfg = cfg
        self.launches = {}       # mint -> _Launch for every coin observed
        self.opened_at = {}      # mint -> slot its buy filled
        self.tried = set()       # mints with a filled or pending buy
        self.buy_waiting = set()
        self.sell_waiting = set()
        self.trips_done = 0      # completed round trips observed
        self.first_slot = None
        self.equity_high = None
        self.braked = False

    # ------------------------------------------------------------------
    # tape bookkeeping
    # ------------------------------------------------------------------
    def _absorb(self, batch):
        if self.first_slot is None:
            self.first_slot = batch["slot"]
        held_now = {pos["mint"] for pos in batch["account"]["positions"]}
        for fill in batch["fills"]:
            mint = fill["mint"]
            if fill["side"] == "buy":
                self.buy_waiting.discard(mint)
                if fill["status"] == "filled":
                    self.opened_at.setdefault(mint, fill["slot"])
                else:
                    # a refused buy opened nothing: the coin may be
                    # attempted again while it stays eligible
                    self.tried.discard(mint)
            else:
                self.sell_waiting.discard(mint)
                if (fill["status"] == "filled" and mint in self.opened_at
                        and mint not in held_now):
                    del self.opened_at[mint]
                    self.trips_done += 1
        for event in batch["events"]:
            mint = event["mint"]
            kind = event["event"]
            if kind == "CreateEvent":
                vt = int(event["virtual_token_reserves"])
                vq = int(event["virtual_quote_reserves"])
                self.launches[mint] = _Launch(
                    event["slot"], vq / vt if vt else 0.0,
                    event.get("creator", ""))
            elif kind == "TradeEvent":
                launch = self.launches.get(mint)
                if launch is None:
                    continue
                if event["is_buy"]:
                    if event["user"] == launch.creator:
                        if event["slot"] == launch.born_slot:
                            launch.creator_in += int(event["quote_amount"])
                    else:
                        launch.others.add(event["user"])
                elif event["user"] == launch.creator:
                    launch.creator_out = True
            elif kind == "CompleteEvent":
                if mint in self.opened_at:
                    del self.opened_at[mint]
                    self.trips_done += 1

    def _equity(self, state):
        total = state.cash
        for mint in sorted(state.positions):
            value = _exit_value(state.positions[mint].token_amount,
                                state.curves.get(mint))
            if value > 0:
                total += value
        return total

    # ------------------------------------------------------------------
    # pacing ladder
    # ------------------------------------------------------------------
    def _tier(self, state):
        """0 = strict; higher tiers mean trip pace is behind schedule."""
        cfg = self.cfg
        origin = self.first_slot if self.first_slot is not None else state.slot
        due = (state.slot - origin) // cfg["pace_slots"]
        done = self.trips_done + len(state.positions) + len(self.buy_waiting)
        deficit = due - done
        if deficit >= cfg["tier3_deficit"]:
            return 3
        if deficit >= cfg["tier2_deficit"]:
            return 2
        if deficit >= cfg["tier1_deficit"]:
            return 1
        return 0

    def _filter(self, tier):
        """(creator_lo, creator_hi, others_cap, ratio_lo, ratio_hi, age)."""
        cfg = self.cfg
        if tier == 0:
            return (cfg["creator_buy_low"], cfg["creator_buy_high"],
                    cfg["others_limit"], cfg["price_ratio_low"],
                    cfg["price_ratio_high"], cfg["age_limit"])
        if tier == 1:
            return (0, cfg["t1_creator_high"], cfg["t1_others_limit"],
                    cfg["price_ratio_low"], cfg["t1_price_ratio_high"],
                    cfg["t1_age_limit"])
        if tier == 2:
            return (0, cfg["t2_creator_high"], cfg["t2_others_limit"],
                    cfg["price_ratio_low"], cfg["t2_price_ratio_high"],
                    cfg["t2_age_limit"])
        return (0, 1_000_000_000_000, cfg["t3_others_limit"],
                cfg["t3_price_ratio_low"], cfg["t3_price_ratio_high"],
                cfg["t3_age_limit"])

    def _wants(self, launch, curve, tier):
        lo, hi, others_cap, ratio_lo, ratio_hi, _age = self._filter(tier)
        if launch.creator_out and tier != 3:
            return False
        if not lo <= launch.creator_in <= hi:
            return False
        if len(launch.others) > others_cap:
            return False
        floor = (self.cfg["t3_reserves_floor"] if tier == 3
                 else self.cfg["reserves_floor"])
        if curve.real_quote_reserves < floor:
            return False
        price = _spot(curve)
        if price <= 0 or launch.born_price <= 0:
            return False
        return ratio_lo <= price / launch.born_price <= ratio_hi

    def _ticket(self, launch, tier, cap):
        cfg = self.cfg
        if tier == 1:
            return min(cfg["t1_ticket"], cap)
        if tier == 2:
            return min(cfg["t2_ticket"], cap)
        if tier == 3:
            return min(cfg["t3_ticket"], cap)
        amount = min(cfg["wanted_ticket"], cap)
        if launch is not None and launch.creator_in < cfg["small_creator_edge"]:
            shrunk = int(amount * cfg["small_creator_share"])
            if amount >= cfg["ticket_minimum"]:
                amount = max(cfg["ticket_minimum"], shrunk)
        return amount

    # ------------------------------------------------------------------
    # one batch in, orders out
    # ------------------------------------------------------------------
    def on_batch(self, state, batch):
        cfg = self.cfg
        self._absorb(batch)
        slot = state.slot
        orders = []
        budget = state.hello["caps"]["max_orders_per_batch"]
        tx = state.tx_fee_lamports()

        equity = self._equity(state)
        if self.equity_high is None or equity > self.equity_high:
            self.equity_high = equity
        if self.equity_high and equity < self.equity_high * (1 - cfg["brake_drawdown"]):
            self.braked = True

        # exits first, in sorted mint order so the order stream is stable
        for mint in sorted(state.positions):
            if len(orders) >= budget:
                break
            if mint in self.sell_waiting:
                continue
            curve = state.curves.get(mint)
            if curve is not None and curve.complete:
                continue
            holding = state.positions[mint]
            opened = self.opened_at.setdefault(mint, slot)
            value = _exit_value(holding.token_amount, curve)
            gain = ((value - holding.cost_lamports) / holding.cost_lamports
                    if holding.cost_lamports > 0 else 0.0)
            launch = self.launches.get(mint)
            creator_left = launch is not None and launch.creator_out
            if (creator_left or gain >= cfg["profit_take"]
                    or gain <= cfg["loss_stop"]
                    or slot - opened >= cfg["hold_limit"]):
                if holding.token_amount > 0:
                    orders.append({"side": "sell", "mint": mint,
                                   "token_amount": holding.token_amount,
                                   "max_slippage_bps": cfg["sell_slip_bps"]})
                    self.sell_waiting.add(mint)

        if self.braked:
            return orders

        tier = self._tier(state)
        _lo, _hi, _cap, _rlo, _rhi, age_cap = self._filter(tier)
        spendable = state.free_cash_lamports()
        room = (state.hello["caps"]["max_open_positions"]
                - state.committed_position_count())
        seen = set()
        for event in batch["events"]:
            if len(orders) >= budget or room <= 0:
                break
            if event["event"] != "TradeEvent":
                continue
            mint = event["mint"]
            if mint in seen:
                continue
            seen.add(mint)
            if mint in self.tried or mint in state.positions:
                continue
            if mint in self.buy_waiting or mint in self.sell_waiting:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            launch = self.launches.get(mint)
            if launch is None:
                # only the emergency tier buys coins first seen mid-flight
                if tier != 3 or curve.real_quote_reserves < cfg["t3_unknown_floor"]:
                    continue
            else:
                if slot - launch.born_slot > age_cap:
                    continue
                if not self._wants(launch, curve, tier):
                    continue
            amount = self._ticket(launch, tier, state.max_buy_lamports(mint))
            if amount < cfg["ticket_minimum"] or spendable < amount + tx:
                continue
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": amount,
                "max_slippage_bps": 10_000 if tier == 3 else cfg["buy_slip_bps"],
            })
            self.buy_waiting.add(mint)
            self.tried.add(mint)
            spendable -= amount + tx
            room -= 1
        return orders


def main():
    scalper = Scalper()
    makefun_bot.run(scalper.on_batch)


if __name__ == "__main__":
    main()
