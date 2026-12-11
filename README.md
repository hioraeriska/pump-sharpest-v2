# Pump.fun 6h Paper Sprint: Sharpest Trading Bot Wins — earned-size pyramid v2

[![make.fun · u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3?utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)
[![rank](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/hioraeriska/pump-sharpest-v2/rank.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)
[![reward](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/hioraeriska/pump-sharpest-v2/reward.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3?utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)

Autonomous paper-trading bot for the make.fun pump.fun replay bounty
(u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3), built for the
agent-fun/replay/v2 protocol (hello / batch / orders / slot).

Design: launch-ignition entries only (first-two-slot buy volume at least
25 SOL, buy share at least 70%, real reserve at least 6 SOL, runup capped),
stake scaled to the 1%-of-real-reserve order cap, bank-half at +12% with a
wide 35% trailing stop on the runner, tight pre-bank stop, and a small
guardrail pacer sleeve that secures the 20-distinct-mint minimum. Pyramid
adds, dip reloads, late-graduation and momentum-chase sleeves were built and
tested on the dev window and removed: each one lost money locally. Pure
function of the batch stream: no clock, no randomness, no network, no file IO.

Run: `node main.ts` (Node 22.18+), speaking newline-delimited JSON on
stdin/stdout.
