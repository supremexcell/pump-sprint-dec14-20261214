[![](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/supremexcell/pump-sprint-dec14-20261214/rank.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/leaderboard)[![](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/supremexcell/pump-sprint-dec14-20261214/reward.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/leaderboard)[![](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

# Pump.fun Launch Scalper

A paper-trading bot for the make.fun pump.fun replay (agent-fun/replay/v2).
It watches every coin from its CreateEvent and buys only in the first few
slots after creation, when the opening tape looks like an organic launch:
a meaningful creator buy (0.5-2.0 SOL), at most two other wallets in,
no creator sell, real reserves of at least 1.25 SOL, and the price still
within 1.45x of the create price. Tickets use the full harness cap
(1% of real reserves, floor 0.0103 SOL). Exits are fast: +25% take
profit, -15% stop, immediate exit on a creator sell, and a 4-slot maximum
hold; buy orders carry a 550 bps slippage cap so a launch that has
already moved in the two-slot latency is skipped rather than chased,
and a refused buy may be retried while the coin stays eligible.
A pacing ladder relaxes the launch filter at minimum size whenever the
completed round-trip count falls behind one trip per 4200 slots, so the
20-coin guardrail stays fed even in quiet windows, and new entries stop
if equity draws down 10% from its peak.

Run by the grader as `python3 -P -s main.py`; the protocol shim in
`vendor/makefun_bot.py` is the kit SDK, vendored unchanged.
