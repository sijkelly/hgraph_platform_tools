# Backing up and restoring a deployment

`hgraph-tools backup` writes everything a deployment holds to one file: the order log and what its
decisions were checked against, trades and their booked files, proposals, price requests, credit messages,
people and roles, parties, portfolios, credit limits, and reference prices. It works the same on SQLite and
PostgreSQL, and a backup of one can be restored to the other.

**Not in a backup:** `.env`, `PRODUCTS_FILE`, `ETRM_MAPPING_FILE`, and anything held by Kafka, the sign-in provider
or the AI model's vendor. Keep copies of the first three yourself, with secrets in your own secret store. EV rates,
the order-lifecycle analytics store and the legacy `static-admin` database are not included either.

The commands below are for the Docker set-up in the README. Without Docker, use just the part from `hgraph-tools`
on, with `--db-dir` if the databases are not in `API_DB_DIR`.

## Back up

The API can stay running.

```bash
mkdir -p backups
sudo chown 10001 backups   # Linux only: the user the container runs as must be able to write here
docker compose run --rm -v "$PWD/backups:/backups" api hgraph-tools backup create --to /backups --keep 30
```

The file is read back and its orders rebuilt before it gets its final name, so a half-written one is never mistaken
for a good one. `--keep 30` then deletes this deployment's older backups beyond the newest 30. The command exits
with an error if anything fails, and deletes nothing in that case.

- **Schedule it**, for example with cron, and be told when it fails. Anything entered after the last backup is
  lost if the server is. Hourly is a sensible start for a trading desk. For less loss than that, use PostgreSQL
  with your database team's own continuous backup, and this as well.
- **Copy it off the server, encrypted.** A backup on the server is lost with it. The file holds customer data and
  is **not encrypted**; only its owner can read it.

## Check a backup

```bash
docker compose run --rm -v "$PWD/backups:/backups" api hgraph-tools backup verify /backups/oms-20270104T180000Z.tar.gz
```

## Restore

A restore only writes to an empty deployment. It refuses one that has data or is running, and a backup from
another `TENANT_ID`. If it fails part way, it takes away what it wrote.

1. Stop the API: `docker compose stop api`.
2. Make an empty place for the data, keeping what is left of the old data until the end. Set a new
   `COMPOSE_PROJECT_NAME` in `.env`, which gives compose new, empty volumes. If the database is PostgreSQL on a
   server of its own, set a new `DATABASE_SCHEMA` as well.
3. Restore:

   ```bash
   docker compose run --rm -v "$PWD/backups:/backups" api hgraph-tools backup restore /backups/oms-20270104T180000Z.tar.gz
   ```

4. **Before starting the API, think about the ETRM.** Trades that were waiting to be sent when the backup was taken
   are sent when the API starts. If they were sent after the backup, the ETRM gets them a second time. They carry
   the same trade IDs, so check that the ETRM ignores a repeat.
5. Start it with `docker compose up -d`, and run `docker compose exec api hgraph-tools customer status`.
6. Compare today's orders and trades with the ETRM. A trade that is in the ETRM but not here was made after the
   backup: enter it again only if it will not be sent twice.

## Rehearse it

A backup nobody has restored is a guess. Before a pilot starts, and every few months, restore one on **another
machine**, with `TRADE_KAFKA_TOPIC`, the `ETRM_*` settings and the credit topics unset. Otherwise the rehearsal
sends waiting trades to the real ETRM. Keep `TENANT_ID` the same. Compare the orders and trades with the live system, and note how long
it took.

## Moving from SQLite to PostgreSQL

Stop the API, back up, set `DATABASE_URL`, and restore. The booked trade files stay on the API's disk, so give it
a new `API_DB_DIR` or volume too.
