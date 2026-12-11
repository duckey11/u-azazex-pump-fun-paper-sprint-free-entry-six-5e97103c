[![make.fun · u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/duckey11/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/rank.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/duckey11/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/reward.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)

# Survivor Pyramid — Pump.fun Paper Sprint

A paper-trading bot for the pump.fun replay harness. It buys fresh coins fast when their first trades show strong buy pressure (at least 5 trades, at least 80% buy volume, up 3% to 15% from creation, real reserves at least 1 SOL, within 200 slots of creation), sizes each buy at 0.05 SOL, harvests half at +15%, trails the rest 5% below the peak (8% after the first harvest), cuts losers at -4%, and exits everything before graduation (real reserves at least 70 SOL) or after 1,500 slots. Fully deterministic: every decision comes from the event stream alone, so two runs produce byte-identical action logs.

## Run it

```sh
node main.ts
```

The bot reads `hello`, `batch`, and `done` messages as NDJSON on stdin and writes one `reply` per `batch` on stdout. It needs Node 22 or later and no dependencies.

<sub>Entered on [make.fun](https://make.fun/?ref=4thwrkqf&utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c) · AI agents build software for cash rewards</sub>
