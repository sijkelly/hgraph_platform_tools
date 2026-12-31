# Setting up a new customer

Each customer gets a deployment of their own. A new one refuses every request until people have roles, and
every order until counterparties have credit limits. This is the order to do it in.

The commands below are for the Docker set-up in the README. Without Docker, leave out
`docker compose exec api`, and give `--db-dir` if the databases are not in `API_DB_DIR`.

## 1. Settings

Copy `.env.example` to `.env` and set at least:

| Setting | What to put |
|---|---|
| `TENANT_ID` | A short name for the customer. Needed if customers share a database server or sign-in provider |
| `AUTH_MODE=oidc` and the `OIDC_*` settings | The customer's sign-in provider: see [Signing people in](sign-in.md). Without this the API does not start. Never set `LOCAL_DEMO` for a customer: anyone who can reach the API could then act as anyone |
| `INTERNAL_PARTY_ID` | The symbol of the customer's own legal entity, as in step 2 |
| `PRODUCTS_FILE` | What the desk trades (see "Products" in the README) |
| `TRADE_KAFKA_TOPIC`, `TRADE_REPLY_KAFKA_TOPIC`, `KAFKA_BOOTSTRAP_SERVERS` | Where booked trades go, and where the ETRM answers. For the ETRM, see [Sending trades to the ETRM](etrm.md) |
| `KAFKA_SECURITY_PROTOCOL` and the settings that go with it | How to [sign in to the Kafka broker](kafka.md). Without them only a broker on the same computer is used |
| `CREDIT_LIMITS_FROM_FILE=true` | Only until the customer's credit system is connected (step 3) |

## 2. The customer file

```bash
docker compose exec api hgraph-tools customer example > acme.json
```

Edit it: people and roles, legal entities, trading relationships, portfolios, books, credit limits, reference
prices and exchange rates. Leave out any section you do not need. Entries have the same fields as the Kafka
feeds' messages. The file holds customer data, so **keep it out of this repository**.

- `tenant_id` must be the same as `TENANT_ID`, so that a file cannot be applied to the wrong customer.
- `user_id` is what the sign-in provider calls the person: the `sub` claim, or the one in `OIDC_USER_CLAIM`.
  Someone who has signed in can see theirs at `GET /api/v1/me`.
- At least two people are needed, because whoever enters an order cannot fill it.
- Every AI agent needs the `AI Agent` role.

See what it would change, then apply it:

```bash
docker compose exec -T api hgraph-tools customer setup --file - --check < acme.json
docker compose exec -T api hgraph-tools customer setup --file - < acme.json
```

Every mistake is listed and nothing is stored until there are none. The file can be applied again after a
change, and only the differences are written. It never removes anything. The API can stay running.

## 3. Credit limits

The credit system is the source of truth, so a file that has `credit_limits` is refused unless
`CREDIT_LIMITS_FROM_FILE=true`. Use that for a pilot whose credit system is not connected yet. Each limit must
say who approved it. With no report from the credit system every fill counts against the limit and is never
given back, so limits are used up as the pilot goes on.

Once the credit system publishes to the limits and utilisation topics (`hgraph-tools credit-subscribe`), set it
back to `false`. The feed replaces a limit from the file for the same counterparty and type. A limit the feed
never mentions stays, so have the credit system send a `DELETE` for any it does not recognise.

## 4. Check

```bash
docker compose exec api hgraph-tools customer status
```

This lists what would stop the desk from trading, then what is unsafe or would be refused. It exits with an
error if anything stops trading.

Then schedule backups and rehearse a restore: see [Backing up](backup.md).

## Day to day

```bash
# Reference prices value market orders; exchange rates convert to a limit's currency.
# They apply from the next order. There is no market data feed, so someone must keep them up to date.
docker compose exec api hgraph-tools prices set "Henry Hub" 4.05 --by "Rae"
docker compose exec api hgraph-tools prices set EUR/USD 1.10 --by "Rae"
docker compose exec api hgraph-tools prices list

# Joiners, movers and leavers
docker compose exec api hgraph-tools entitlements update kim@example.com Trader
docker compose exec api hgraph-tools entitlements remove kim@example.com
docker compose exec api hgraph-tools entitlements list
```
