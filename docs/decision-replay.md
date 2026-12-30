# Checking that a new version makes the same decisions

`hgraph-tools replay` takes every order message a deployment has processed, puts it through the order engine again,
and lists each one that this version would decide differently. Use it before an hgraph upgrade or a change to the
credit or permission checks. It also shows an auditor that a decision follows from what was known at the time.

It writes nothing, books no trade and sends no message. The API can stay running.

```bash
hgraph-tools replay --db-dir data/
```

With Docker, run it from the **new** image against the existing data, before switching over:

```bash
docker compose build api
docker compose run --rm api hgraph-tools replay
```

It exits with an error if any decision differs. A difference is not always a fault: a change made on purpose, even to
the wording of a refusal, shows up as well. Read each one before deciding.

## What it relies on

The engine records what each decision was checked against, in the table `engine_inputs` beside the order log: credit
limits and use, permissions, prices and exchange rates, and its own settings, each time one of them changes. Backups
include it.

- Messages from before this was recorded can't be decided again. The command says how many it left out.
- If an input can't be recorded, orders go on, and the log says `Engine inputs could not be recorded`. The replay
  may then show differences that aren't real.
- It covers the order engine's decisions, not reading an order from text, booking or delivery.
