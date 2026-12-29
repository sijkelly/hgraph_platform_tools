# Demo

Runs one story through the real platform: a client message arrives, an order is drafted from it, credit blocks
an order that is too big, a person confirms one that fits, and the trade reaches a stand-in for the ETRM.
Every company, person, message and number is made up.

## Run it

You need Docker, with `hg_oap` (branch `platform-tools-extensions`) and `hgraph_oms_ui` checked out next to this
repository. The first start builds the images and takes several minutes; later ones reuse them.

```bash
scripts/demo/run.sh --fresh    # start from the beginning
scripts/demo/run.sh            # start again, keeping what happened last time
scripts/demo/run.sh --stop
```

| Page | Address |
|---|---|
| Client inbox and stand-in ETRM | http://localhost:8090 |
| Trading platform | http://localhost:5180 |

It has its own containers, data and ports and does not read `.env`, so it can run beside another local
installation. `--fresh` deletes only the demo's own data.

## The story

Sign in to the trading platform as Sarah in one browser window and as Tom in a private window.

1. **Send 1, Tarnwick Utilities.** The draft appears under Proposals. Sarah confirms it. 50 MW looks small, but
   over the whole year it is worth about $21m, more than the client's remaining credit, so it is refused.
2. **Send 2, Larkmoor Energy.** Sarah confirms the draft and it becomes an order.
3. **Tom** opens it under Orders, accepts it and records the fill. Sarah cannot, because whoever entered an order
   may not fill it.
4. The trade appears in the stand-in ETRM.
5. **Send 3, Pellbrook Gas** (optional). The message is unclear, so nothing is drafted and it goes to a person.

## What is real

| Part | |
|---|---|
| Reading the messages | Prepared in advance. No AI is called, and each draft says so |
| Client inbox, and the agent that watches it | Demo only (`stage.py`) |
| Checking and storing drafts, permissions, credit check, orders, fills, booking | The platform |
| Delivery of the trade | The platform, over a real Kafka broker on this machine |
| ETRM | Stand-in that shows what arrives. No ETRM is connected |

## Live AI reading

`scripts/demo/run.sh --live <settings file>` sends each message to the API's order parser instead. The file holds
the API's AI model settings (see `.env.example`), one `NAME=value` per line. Keep it outside the repository if it
holds a key. For a model running on this machine, use the address `host.docker.internal` rather than `localhost`.
Each message sent makes one call to the model, which may cost money: the platform's own rules read plain orders without
AI, but not messages as chatty as these. If the call fails nothing is drafted, the message goes to a person and the
page says why; it never falls back to a prepared reading. Go back to prepared readings by starting without `--live`.
