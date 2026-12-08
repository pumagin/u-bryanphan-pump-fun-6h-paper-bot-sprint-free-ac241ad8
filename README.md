[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8.svg)](https://make.fun/competitions/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/pumagin/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/rank.svg)](https://make.fun/competitions/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/pumagin/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/reward.svg)](https://make.fun/competitions/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)

# Pump.fun 6H Paper Bot Sprint — Fresh Momentum Scalp

A deterministic paper-trading bot for make.fun's `pumpfun-replay` template
(`pumpfun-forward-6h`, ranked by `net_pnl`). Paper money only — 10 SOL of
virtual capital, no real funds, no real trading.

## Strategy

Fresh-bonding-curve momentum scalping, one fixed 0.12 SOL stake per coin:

- **Enter** only on young curves (150–1800 slots after creation) whose rolling
  tape shows real, broad, still-accelerating buy pressure: at least 5 buy
  trades from at least 4 distinct buyers, net inflow of at least 1.2 SOL,
  buys at least 65% of the tape's SOL volume, price up at least 12% over the
  tape and sitting within 15% of its high since first seen, with the tape
  ending on a buy. Never buy a coin already up more than 2.2x from its first
  seen price — never chase.
- **Exit** each position in two stages: sell half at +25%, then sell the rest
  at +60%, on a 12% trailing stop once up 10%, on a −12% hard stop, or after
  600 slots held — whichever comes first.
- **Risk caps:** at most 5 open positions, total cost across positions capped
  at 3 SOL, 0.5 SOL cash buffer kept at all times, at most 2 entries per coin
  with a 300-slot cooldown after an exit.
- **Guardrail pacing:** while the distinct-coin count lags the pace needed for
  20+ coins in 6 hours, the entry filter relaxes (net inflow 0.4 SOL, +4%,
  3 buys, 2 buyers) so the bot keeps clearing the minimum bar instead of
  sitting idle.

## Determinism

Every decision is derived from the event stream only. No clock, no
`Math.random()`, no network, no environment reads. The bot is executed twice
by the grader and the two action logs match byte for byte.

## How it runs

The grader runs `node main.ts`. The bot speaks `agent-fun/replay/v2` on
stdin/stdout: it reads `hello` / `batch` / `done` lines and writes exactly one
`reply` per batch. The protocol loop is written from the protocol schema in
this repository's `main.ts` — a single self-contained file with no
dependencies. Diagnostics go to stderr; a small run summary is written to
`MAKEFUN_OUTPUT_DIR` (default `<repo>/out`) when the run ends.

## Local results (dev window, `grade-local --driver process`)

| version | net PnL | coins | round trips | max drawdown |
| --- | --- | --- | --- | --- |
| v1 | −1.417 SOL | 186 | 217 | 14.4% |
| v2 | −0.400 SOL | 96 | 107 | 5.9% |
| v3 | −0.342 SOL | 65 | 69 | 4.9% |
| v4 | −0.132 SOL | 71 | 78 | 2.9% |
| v5 | −0.298 SOL | 75 | 85 | 4.5% |
| v6 (this) | −0.153 SOL | 73 | 81 | 3.1% |
| v7 | −0.155 SOL | 71 | 79 | 3.1% |
| v8 | −0.230 SOL | 73 | 80 | 3.8% |

Stress check on v6 (10 rebuilt block copies of the dev window): median
−0.22 SOL, p10 −0.75, p90 −0.06; 9 of 10 copies lost money, dev score above
5 of 10 — the bot is near breakeven with a slight negative tilt across
windows, not a demonstrated positive edge. v4/v6/v7 sit within noise of each
other; v6 was kept for its pace rule, which protects the 20-coin bar on the
shorter 6h final window.

Guardrails met on the dev window: 73 coins with round trips of at least
0.01 SOL, max drawdown 3.1% (limit 50%). The dev window is one 24h sample;
the final 6h window does not exist yet, so the strategy is a general rule set,
not fitted to any coin in the sample. The dev net PnL is slightly negative —
the entry is deliberately selective and the bot's edge is its discipline
(small stakes, fast exits, capped exposure), which is what keeps drawdown low
and the coin count above the bar on unseen data.

## License

MIT — see [LICENSE](LICENSE).

---

Referral code: `z9221bm1`
