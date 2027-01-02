# hgraph_platform_tools

Platform tooling built on top of the [hgraph](https://github.com/hhenson/hgraph) forward propagation graph framework.
Provides an order management API, trade booking, entitlements management, static data administration, and
notification pipelines for commodity and financial trade processing.

## Features

### Order Management API (`hgraph_api`)
- **REST + WebSocket** — FastAPI service for orders, credit, parties, portfolios and entitlements
- **Pre-trade credit check** — Orders are rejected when they would breach a counterparty credit limit, or
  cannot be checked against one (see [Credit check](#credit-check))
- **Natural-language order entry** — Free text or pasted chat read into order fields by fixed rules, with an AI model of your choice for the rest
- **UI** — Served to the [hgraph_oms_ui](https://github.com/sijkelly/hgraph_oms_ui) React front end

### Order Core (`hgraph_oms`)
- **Lifecycle state machine** — Pending → Working → Partially Filled → Filled, with reject, amend and cancel;
  invalid transitions are refused with a reason
- **Pre-trade checks** — Credit (including other open orders and unreported fills) and entitlements
- **Fill checks** — A fill at a price worse than the order's limit is refused, and so is a fill by whoever
  entered or amended the order (see "Entitlements")
- **hgraph order book** — The checks and state machine run as an hgraph node, identically live or in simulation
- **Event log and replay** — Every message and its outcome is appended to SQLite; orders are rebuilt from the
  log on restart
- **Real-time engine** — `OrderEngine` runs the graph on a thread so synchronous callers can submit and wait.
  The `hgraph_api` order endpoints and the `/ws/orders` feed run on it; orders are stored in
  `order_events.db` in the API's `--db-dir`.
- **Fills become trades** — Each fill is a trade ticket that is mapped by the booking pipeline and written to
  `booked_trades/` (override with `TRADE_OUTPUT_DIR`). The outcome is recorded per trade, a failure keeps its
  reason, and any fill not yet booked is booked on restart. `GET /api/v1/trades` and
  `GET /api/v1/orders/{id}/trades` show the status. Instrument names are resolved through the
  [product list](#products).
- **Delivery to the ETRM over Kafka** — Set `TRADE_KAFKA_TOPIC` (brokers from `KAFKA_BOOTSTRAP_SERVERS`) and
  each booked trade is published to that topic, keyed by trade ID, from a background thread. A trade stays
  `Pending` and is retried until the broker acknowledges it. Trades left waiting when the API stops are sent when
  it starts again. Delivery is at-least-once, so consumers should ignore a trade ID and version they have already
  processed.
  `GET /api/v1/trades?undelivered=true` lists what is still waiting. While the broker is down, everything waits
  in order. One trade that cannot be sent (its file is missing, or the broker refuses it as too large) does not
  hold up the others: it stays `Pending` with `delivery_detail` starting "Cannot be sent", and is tried again
  every minute or so until someone puts it right.
- **Confirmation from the ETRM** — Reaching the topic is not the same as being booked. Set `TRADE_REPLY_KAFKA_TOPIC`
  to the topic the ETRM side answers on, and each trade shows `Acknowledged` with its deal number, `Rejected` with
  the reason, or `Waiting`. Rejected trades, and any not answered within five minutes, are raised as alerts and
  listed by `GET /api/v1/trades?unconfirmed=true`. The answers are described in [docs/etrm.md](docs/etrm.md).
- **ETRM** — Set `ETRM_MAPPING_FILE` and `ETRM_URL` to send trades as deal requests in the customer's own
  ETRM names, and keep the deal number the ETRM answers with. Not yet run against a real ETRM: see
  [docs/etrm.md](docs/etrm.md).
- **Correcting and cancelling trades** — `POST /api/v1/trades/{id}/correct` changes a trade's quantity, price,
  portfolio or book, and `POST /api/v1/trades/{id}/cancel` takes it away; both need a `reason`. Anything else that
  is wrong (counterparty, product, side, delivery) means cancelling the trade and entering it again. The ETRM gets a
  message with the same trade ID, the next `version` in `partyTradeIdentifier`, the full terms and a
  `changeReason`; `messageType` in the message header is `amendTrade` or `cancelTrade` instead of `newTrade`.
  Versions of one trade are sent in order. A trade that could not be booked goes as a new trade once corrected,
  and is not sent at all if cancelled. The order follows its trades: cancelling a trade of a `Filled` order opens
  the order again for that quantity, so cancel the order too if it should not trade. Credit already reported as
  used is not given back until the credit system reports again.
  `GET /api/v1/trades/{id}/history` shows every version, who made it and why.
- **Desk position** — `GET /api/v1/positions` gives what the desk has bought, sold and is long or short, by product
  and delivery month, in the unit the product is priced in. `net_lots` is the net in lots: above zero is long, below
  is short, and it is empty if the product has no lot size. It counts every trade made here that is not cancelled,
  booked or not, but knows nothing of trades entered straight into the ETRM. A quarter or year is split into its
  months; a total volume is spread evenly over the days. The current month counts in full, and past months are left
  out. Trades that cannot be counted are listed in `uncounted` with the reason.
- **Position against limits** — `GET /api/v1/positions/limits` gives, for each exchange contract with a position limit,
  the lots held in each month and in all, the most that could be if open orders fill, and the limit. The sums are those
  of the check on orders. It is the whole firm's position where the ETRM reports it, and `whole_firm` says which.
- **What a trade message says** — Who trades, the portfolio and the book are in `tradeHeader`. Each leg gives the
  quantity as traded and how often it is delivered (`Term` for a volume, `PerCalendarDay`, `PerMonth`, or `PerHour` for `MW`),
  then `totalNotionalQuantity` over the whole period in `totalNotionalQuantityUnit`, the unit the price is per.
  Prices can be negative. Hours are counted round the clock where the product is delivered.
- **Checking a trade message** — `messageFooter.checksum` is the SHA-256 of the rest of the message, written as
  UTF-8 JSON with sorted keys, no spaces and non-ASCII characters left as they are. `messageHeader.sendingTime`
  is when the message was created, in UTC (`2026-12-29T17:30:00.123456Z`), not when Kafka accepted it.

### Credit check
The credit system is the source of truth: its limits decide. An order that cannot be checked against one is
refused with the reason, and recorded as `Rejected`.

- **What counts** — The utilisation the credit system reports, plus the counterparty's other open orders, plus
  fills made since that report. The report's `as_of_timestamp` must mean "includes our trades executed up to
  this time". If it is missing, unreadable or in the future, every fill counts. Buys and sells are added
  together, not netted.
- **What an order is worth** — Quantity x price over the whole delivery period. `MW` is multiplied by every
  hour of the period (or of its peak or off-peak hours, if the product has them; a month in which the
  clocks change has an hour more or less), and `MMBtu/day` by every day. The unit must fit
  the product. Lots are multiplied up if the product says how big a lot is, and refused if not. An order for an
  instrument that is not in the [product list](#products) is refused.
- **Which limit** — `Total` if there is one, otherwise `Bilateral`. Both must be active and within their dates
  if both exist. `Cleared`, `Intraday` and `Settlement` limits are not used.
- **Futures and listed options** — Not checked against credit unless `CLEARING_BROKER_CREDIT_CHECK=true`. They are
  checked against exchange position limits instead: see [Products](#products).
- **When** — On entry, on every amendment that makes the order bigger, and again when the order is accepted, so
  a limit suspended or withdrawn in between stops it.
- **No limit** — Refused, with no way round it, unless the deployment switches overrides on (below).
- **Zero and negative prices** — Allowed, because power, gas and basis trade there. Such an order counts for the
  size of its price, or for the product's buffered reference price if that is bigger, and never reduces what
  others use. One at exactly zero is refused if there is no reference price.
- **Market orders** — Valued at `CREDIT_REFERENCE_PRICES` plus `CREDIT_MARKET_ORDER_BUFFER` (20%), and refused
  if the product has no reference price.
- **Currencies** — Converted to the limit's currency at `CREDIT_FX_RATES`, and refused if there is no rate.
- **Changing prices and rates** — `hgraph-tools prices set "Henry Hub" 4.05` or `... set EUR/USD 1.10` replaces
  the setting from the next order on, without a restart, and records who set it.
- **Limits from a file** — For a customer whose credit system is not connected yet, and off unless
  `CREDIT_LIMITS_FROM_FILE=true`. See [Setting up a new customer](docs/new-customer.md).

**Who sees it** — Credit is shown to everyone who may view data except traders (whoever has `execute_trade` but not
`manage_settings`). They are told that credit holds an order up, without the figures, unless they entered it.

**Seeing it beforehand** — `GET /api/v1/credit/check` takes the fields of an order as query parameters and
`GET /api/v1/credit/orders/{id}` an order already entered. Both give what the order is worth, what is already
used, the limit and what would be left, from the same sums as the check, and `problem` if it would be refused.
They record nothing and reserve nothing. For a strip that varies, give the check
`months=2027-01:10000` for each month, or `2027-01:10000:72` if the months have their own prices.

**Credit overrides** are off by default. To switch them on, set `CREDIT_OVERRIDE_APPROVALS` to the approvals
an override needs, normally `compliance,credit,senior_management`, and `CREDIT_SYSTEM_KAFKA_TOPIC` to where
the credit system hears about them. The API does not start with the first and not the second. Then:

1. An order whose counterparty has no limit is entered but held: it stays `Pending`, with the reason in
   `credit_hold`, and cannot be accepted.
2. Each approver calls `POST /api/v1/overrides/{order_id}/approve` with their `approval` and a `reason`. Each
   approval has its own role (`Compliance`, `Credit Manager`, `Senior Management`), checked even when
   entitlements are otherwise off; `Super User` has none of them. Approvers must be different people, and not
   whoever entered the order. Any approver can reject the order with `.../decline`.
3. With every approval given, the order can be accepted. Making it bigger first clears the approvals.
4. The override is published to the topic as a `credit.override` message, with the order, its value, who
   approved it and why. `GET /api/v1/overrides` shows
   what is still waiting to be sent.

An override only stands in for a missing limit. It never lifts one that is exceeded, expired or suspended, and
a limit that arrives before the order is accepted takes over.

**Limit extensions** ask credit to raise the limit instead. They are also off by default; set
`CREDIT_LIMIT_EXTENSIONS=true` and `CREDIT_SYSTEM_KAFKA_TOPIC`. They work with or without overrides:

1. An order the limit has no room for, or with no limit at all, is entered but held rather than refused.
2. The desk calls `POST /api/v1/overrides/{order_id}/request-extension` with a `reason`. The limit needed is
   worked out from what is already committed, including held orders that have asked for an extension.
3. The credit system is sent `credit.extension_requested`, and the addresses in `CREDIT_OFFICER_EMAIL` are
   emailed (with the `SMTP_*` settings; the server must support STARTTLS).
4. A `Credit Manager` who did not enter or request it calls `.../approve-extension` or `.../decline-extension`.
   The credit system is sent `credit.extension_approved` or `credit.extension_declined`. Declining rejects
   the order.
5. Approving does not release the order. The credit system raises the limit and publishes it on the usual
   limits topic, and the order can then be accepted if it fits.

Making the order bigger clears the extension, and a new request replaces the earlier one. If the order is
cancelled or rejected while held, `credit.extension_withdrawn` is sent. An extension cannot be asked for a
limit that is expired or suspended, or for an order already accepted. Held orders do not use up credit.

Messages to the credit system are retried until acknowledged and may be sent twice: ignore a `message_id`
already seen.

### AI Layer
- **Order parsing** — `POST /api/v1/orders/parse-nlp` turns free text or a pasted client message into order
  fields with a confidence each. The result carries `warnings` for anything that would stop the order
  submitting or its trades booking.
- **Rules first** — `hgraph_api/services/order_rules.py` reads ordinary trader shorthand ("buy 50k HH Feb 27 @ 3.42
  from ACME", `NGG27`) without AI. It must account for every word: anything it does not recognise is a doubt, and
  only a message with doubts goes to a model. `order_products.py` reads options ("10 lots LNG27 4.00 calls @ 0.12"),
  strips that vary by month ("WTI Q1 27: Jan 10k @ 72, Feb 15k @ 71, Mar 25k @ 70") and physical deals ("HH physical
  at Henry Hub, index + 0.05"). Models are not asked about strikes or months yet, so those doubts go to a person. With no model, the doubts are shown as warnings instead. Product
  nicknames and futures roots are `aliases` and `tickers` on each product in the [product list](#products).
- **Any model, or none** — `AI_PROVIDER`, `AI_MODEL`, `AI_BASE_URL` and `AI_API_KEY` choose the model: ChatGPT,
  Gemini, Claude, or an open-source model on your own server (see `.env.example`). With no provider set, no AI
  is used and nothing is sent. `hgraph_api/services/language_model.py` is the only code that knows about vendors.
- **Parser evaluation** — `uv run python scripts/eval_order_parser.py --dry-run` lists the labelled messages
  in `evals/order_parser/`; with `--yes` it runs them through the parser and reports accuracy per field. The
  shipped cases are synthetic; see `evals/order_parser/README.md`.
- **Proposals, confirmed by a person** — An agent drafts an order with `POST /api/v1/proposals`, which changes
  nothing in the order book. A person confirms it (`POST /api/v1/proposals/{id}/confirm`), which submits the
  order under their name through the normal credit check, or dismisses it. The author of a proposal cannot
  confirm it. Whoever confirms can send changed terms as `order`: the draft stays as it was, and `confirmed_order`
  says what was ordered. It can be for an option, or a strip that varies by month.
- **Price requests** — Sales asks the desk for a price with `POST /api/v1/price-requests`. A trader answers with a
  price and how many minutes it stands (`/{id}/quote`), and can change it or decline. Sales can ask again
  (`/{id}/ask-again`) or place the order at that price (`/{id}/order`), which goes through the normal credit
  check. A quote that has expired, changed or been used is refused, nobody can quote their own request, and an AI
  agent can only read them. The quote for an option is its premium; a strip with a volume for each month gets one
  price for them all.
- **MCP server** — `hgraph-tools mcp --api-url http://localhost:8000 --user-id ai-agent` gives an AI agent
  tools to read orders, trades, counterparties, credit and products and to draft proposals. There is no tool
  that submits, amends, fills or cancels an order. The agent's user needs the `AI Agent` role
  (`hgraph-tools entitlements update ai-agent "AI Agent"`), and the tools do not work without it.

### Products
Set `PRODUCTS_FILE` to a JSON file listing what the desk trades. Without it, four demo products are used.
`hgraph-tools products` prints the list in use, which is a starting point for your own, and
`hgraph-tools products --file products.json` checks one. The API reads the file when it starts, and does not
start with a mistake in it. `GET /api/v1/products` shows the list to the screens and to AI agents.

```json
[
  {
    "name": "Henry Hub Natural Gas",
    "commodity_reference": "NATURAL GAS-HENRY HUB-NYMEX",
    "currency": "USD",
    "price_unit": "MMBtu",
    "asset": "NaturalGas",
    "aliases": ["Henry Hub", "HH"],
    "tickers": ["NG"],
    "timezone": "America/Chicago",
    "exchange": "NYMEX",
    "lot_size": 10000,
    "lot_unit": "MMBtu/month"
  }
]
```

- The first four fields are required. An order can use an alias, and is recorded under the product's name.
- **Lots** — `lot_unit` is the price unit, the price unit `/day` or `/month`, or `MW` for a product priced in
  MWh. With `MMBtu/month`, 10 lots of a quarter are 300,000 MMBtu. The demo sizes are those of the main futures
  contracts (NYMEX `NG` and `CL`, ICE Endex TTF). Other contracts on the same product differ, so set the size
  your desk means.
- **Time zone** — Where the product is delivered, for counting the hours of a `MW` quantity.
- **Peak and off-peak power** — Make each one a product of its own, with `"load": "peak"` or `"load": "off-peak"`,
  the `peak_hours` of a weekday in its time zone (`"07:00-23:00"` for PJM, `"08:00-20:00"` for Germany) and
  `"peak_holidays": "NERC"` where those holidays count as off-peak. A product with no `load` is round the clock.
  `MW` then counts only those hours, and `MWh/day` cannot be used. No other holiday calendar is available yet.
- **Average or bullet** — `"pricing": "average"` settles each month on the average of its daily prices. A bullet
  settles on one: `"last-day"` or `"penultimate-day"` of trading in that month's futures contract. Trade an index
  both ways as two products with different names. The ETRM then needs a template for each. It changes nothing else
  here: credit and position are the same.
- **Changing the list** — Keep a product while any order or recent fill uses it. Without it those cannot be
  valued, and new orders for the same counterparty are refused.
- **Swap or future** — A product books as a fixed-for-floating swap on `commodity_reference`, unless it is an
  exchange future. A future also needs `exchange`, `contract_code` and a lot size:

  ```json
  {
    "name": "Henry Hub Future", "pricing_instrument": "future", "exchange": "NYMEX", "contract_code": "NG",
    "commodity_reference": "NATURAL GAS-HENRY HUB-NYMEX", "currency": "USD", "price_unit": "MMBtu",
    "lot_size": 10000, "lot_unit": "MMBtu/month", "tickers": ["NG"]
  }
  ```

  It is ordered in whole lots of one contract month, and has its own row in the desk's position. Its counterparty is
  the clearing broker, or the exchange if the desk clears its own. Orders are not sent to the exchange; a person records the fill. A ticker such as `NG` can belong to the swap or the future, not both. 

  `"last_trading_days": {"2027-02": "2027-01-27"}` gives the last day each contract month trades, from the exchange's
  own calendar. A new order after that day is refused. For a month that is not listed, orders are refused only once
  the month itself is over, because nothing is guessed; `hgraph-tools customer status` warns when no future days are
  left. Trades made in time can still be recorded, corrected and cancelled. Orders already entered are not cancelled.

  `"position_limits": {"spot_month": 2000, "single_month": 6000, "all_months": 12000}` is the most lots the desk may
  hold, long or short, and is required: without any, orders are refused. Use the exchange's limits, or lower ones of
  your own; any of the three can be left out. `"spot_month_from": {"2027-02": "2027-01-22"}` says when a month's spot
  limit starts; without a date it always applies. Every trade and open order counts, as if none on the other side
  filled, and an order that brings the position down is never refused. A mini or an option with the same `exchange`
  and `commodity_reference` counts by size towards the one product that has the limits, an option at its full size
  because its delta is not known. Only trades made on this platform are counted unless the ETRM reports
  [the firm's position](docs/etrm.md#the-firms-position). Without that, if the firm also trades these contracts
  elsewhere, give only the part of the limit this desk may use. The firm can also
  [send its limits](docs/etrm.md#the-firms-limits), which then replace the ones here.

  Futures and listed options do not use credit limits, as margin covers them. For a desk with a clearing broker, set
  `CLEARING_BROKER_CREDIT_CHECK=true` to check them against the broker's credit limit as well, at full value.
- **Option** — `"pricing_instrument": "option"` and `"exercise_style": "European"` (or `"American"`). With an
  `exchange`, `contract_code` and lot size it is a listed option, ordered in whole lots of one contract month like a
  future. Without a `contract_code` it is over the counter: ordered in the units of a swap, over any period, and
  `pricing` says what it settles on (`"average"` makes it an average-price option).

  An order needs `option_type` (`Call` or `Put`) and `strike`, and its price is the premium. Credit counts an
  over-the-counter option bought or sold at its strike times its quantity, as a swap at that price would. Options are apart in the desk's
  position, by strike: they are not turned into an equivalent in futures.
- **Physical** — `"pricing_instrument": "physical"` is delivered at a fixed price. It needs a `delivery_point` and an
  `asset` (`NaturalGas`, `Oil`, `Electricity` or `Coal`), and can state `delivery_terms` such as `"Firm"`. Each
  delivery point is a product of its own, ordered in the units of a swap, over any period.

  `"physical_index"` is priced against `commodity_reference` instead. The order's price is then a differential to that
  index, such as `-0.05`, and can be zero. Set a reference price for the product, the index's own level: credit counts
  the index with the usual buffer, plus any differential above zero, and orders are refused without one. The
  position shows what is delivered, which for these is not a price risk. In a strip, the months can have different
  volumes, but a differential of each month's own must be above zero.

- **Basis swap** — `"pricing_instrument": "basis_swap"` swaps one index for another. The buyer receives
  `commodity_reference` and pays `basis_reference` plus the order's price, which is a differential such as `-0.45`.
  It is ordered in the units of a swap, over any period. Like an index-priced delivery it needs a reference price, the
  level of its own index, and credit counts the whole of that.
- **Tenor** — An order's `delivery_period` is a month (`Feb 2027`), a quarter (`Q1 2027`), a calendar year (`Cal 2027`),
  a strip (`Feb 2027 to Nov 2027`) or any dates (`12 Feb 2027 to 14 Nov 2027`). A unit per month, such as a lot of gas,
  counts part of a month by its days: 10 lots for 14 of February's 28 days are 5 lots' worth. An exchange's contract
  is for one whole month, and volumes can only vary by month over whole months.
- **Portfolio** — The trade message has a portfolio and a book. People give the portfolio only, and the book is sent the
  same unless an order that came through the API has its own.

### Database
- **SQLite by default** — With nothing configured, each store is a SQLite file in the API's database
  directory. Good for development and demos.
- **PostgreSQL** — Set `DATABASE_URL=postgresql://user:password@host:5432/dbname` (and install the `postgres`
  extra) and the order log, trade bookings, proposals, parties, portfolios, credit and entitlements all use
  that database. Tables are created on first use. The Kafka subscribers and `hgraph-tools entitlements` read
  the same setting, so they write where the API reads. Existing SQLite data is not picked
  up by itself: move it with a backup (see [Backing up](docs/backup.md)).
- **One engine per database** — The order engine holds a PostgreSQL advisory lock on its schema, so a second
  API instance pointed at the same database refuses to process orders (`503`) rather than run a second,
  diverging order book. After a crash the lock is released with the connection and a restart takes over.
- **Still SQLite only** — EV rates, the order-lifecycle analytics store and the legacy `static-admin` pipeline.

### Tenancy
- **One deployment per customer** — Each customer gets its own API process, and with it its own order engine,
  order log, reference data and entitlements. Nothing in one deployment can read another's orders. Set
  `TENANT_ID` to name the customer a deployment serves; leave it empty for a single-tenant installation.
- **Shared PostgreSQL** — Customers can share one database server. With `TENANT_ID=acme` the order data lives
  in the schema `tenant_acme` (created on first start; override with `DATABASE_SCHEMA`), and the engine's
  single-writer lock is per schema, so each customer's engine runs independently.
- **Shared identity provider** — If customers sign in through the same provider, set `OIDC_TENANT_CLAIM` to
  the claim that names the user's organisation (`tid` for Entra ID, `org_id` for Auth0). A token whose claim
  is not this deployment's `TENANT_ID` is refused, even though the provider signed it.
- **Per customer, set separately** — `API_DB_DIR` (or a separate Docker volume) for booked trade files,
  `TRADE_KAFKA_TOPIC` and `INTERNAL_PARTY_ID`. Two customers must not share a trade topic. On SQLite, also
  `ENTITLEMENTS_DB_PATH`.

### Monitoring
- **Health** — `GET /api/v1/health` answers `503` if the order engine or its database is not working. The Docker
  health check uses it.
- **Status and metrics** — `GET /api/v1/status` says what needs attention, such as trades the ETRM has not
  acknowledged. `GET /metrics` gives the same as numbers for Prometheus and similar, once `METRICS_TOKEN` is set.
  See [Monitoring a deployment](docs/monitoring.md), which has example alerts.

### Settings
- **Prices and rules** — `GET /api/v1/settings` gives the reference prices and exchange rates in use, who set
  each and when, and the rules in force. Any role that can read may ask.
- **People** — `GET /api/v1/settings/people` lists who has which role. It needs `manage_settings`, which only
  `Super User` has.
- **Changing them** — With `manage_settings`, `POST /api/v1/settings/prices`, `/fx-rates` and `/people` set a
  reference price, an exchange rate or someone's role, from the next order on. Nobody can change their own role,
  and an AI agent's cannot be changed here. `GET /api/v1/settings/changes` says who changed what, from what and
  when; changes made with `hgraph-tools` are not in it. The rules in force still change only in the deployment's
  settings.

### Authentication
- **Local demos (`AUTH_MODE=header`, the default)** — The caller is whoever the `X-User-Id` header says.
  Nothing verifies it, so the API then answers only the computer it runs on, and refuses to start on an address
  others can reach. In a container every caller looks like another computer: `LOCAL_DEMO=true` says that its port is
  open to this one alone, as in `compose.yaml`.
- **OpenID Connect (`AUTH_MODE=oidc`)** — Every request and WebSocket connection must carry a bearer token
  from your identity provider (Entra ID, Okta, Auth0, Keycloak, ...). Set `OIDC_ISSUER` and `OIDC_AUDIENCE`;
  the signing keys are found through the issuer's discovery document. The token's signature, issuer, audience
  and expiry are checked, and `X-User-Id` is ignored. The server refuses to start if the settings are
  incomplete. [Signing people in](docs/sign-in.md) says what to set up at the provider.
- **User IDs** — The user ID is the token's `sub` claim, or the claim named by `OIDC_USER_CLAIM` (for example
  `preferred_username`). Entitlements must be granted to that same ID. `GET /api/v1/me` shows who the API takes you to be.
  A signed-in user with no role can do nothing else.
- **WebSockets** — Send the token in the `Authorization` header, or from a browser as the subprotocol pair
  `new WebSocket(url, ["bearer", token])`.
- **Agents** — Give the MCP server its own service account: set `OMS_TOKEN_URL`, `OMS_CLIENT_ID` and
  `OMS_CLIENT_SECRET` (client-credentials grant, renewed automatically), or `OMS_API_TOKEN` for a fixed token.
  Give that account's user ID the `AI Agent` role. Because the agent's identity comes from its token, it
  cannot pass itself off as a person.

### hg_oap Adapters (`hgraph_oap_adapter`)
- **Domain adapters** — Convert `hg_oap` swaps, parties, order lifecycle events and regulatory
  reports into booking-pipeline and data-lake records
- **EV rates** — Kafka subscriber and SQLite store for sales expected-value rates

### Trade Booking Pipeline
- **Commodity instruments** — Swap (fixed/float and float/float), Option, Forward, Future, Swaption, Physical (gas, bullion)
- **FX and Cash trades** — Currency pair mapping, fee/margin payments
- **FpML-like output** — Trades are mapped to a structured JSON format modelled on FpML
- **Message wrapping** — Headers, footers, and checksums for downstream systems
- **Batch processing** — Process directories of trade files with structured result reporting
- **Error recovery** — Per-trade error isolation, dead-letter quarantine for failed trades
- **Kafka integration** — Send messages with configurable retry and exponential backoff

### Entitlements
- **Role-based access control** — Every API request needs a role that allows it. Roles are listed in
  `hgraph_entitlements/example_code.py` and given with `hgraph-tools entitlements update <user> "<role>"`,
  which takes effect on the user's next request.

  | Role | Read | Enter orders, confirm proposals | Accept, reject and fill |
  |---|---|---|---|
  | Trader, Trading Manager, Super User | Yes | Yes | Yes |
  | Sales, Sales Manager | Yes | Yes | No |
  | AI Agent | Yes | No, only draft proposals | No |
  | Read_only, Ops, Middle Office, FinCon, Compliance, Credit Manager, Senior Management | Yes | No | No |
  | Dev, Production Support | No | No | No |

  Sales can amend, cancel and ask for a limit extension only on orders they entered; traders on any. Everyone
  who can read sees all orders and credit limits: there is no restriction by desk or by client.
- **AI agents** — A user with the `AI Agent` role can only read and draft, whatever the settings below and
  whatever else the role is given. The role is how the platform knows a user is not a person, so give it to
  every agent. An agent without it is refused as an unknown user while entitlements are on, but is treated
  like anyone else if they are off.
- **Entering and filling** — Whoever entered or amended an order cannot fill it, `Super User` included. A desk
  too small to split the two can set `ORDER_ALLOW_SELF_FILL=true`.
- **Correcting and cancelling trades** — Needs `correct_trade`, which `Trader`, `Trading Manager` and
  `Super User` have. To let another role do it, add the action to that role in
  `hgraph_entitlements/example_code.py`. For a customer who only makes such changes in the ETRM, set
  `TRADE_CORRECT_ALLOWED=false`, `TRADE_CANCEL_ALLOWED=false` or both. Whoever entered or amended the order cannot do it, unless
  `ORDER_ALLOW_SELF_FILL=true`. An AI agent never can.
- **Sending a refused trade again** — Needs `resend_trade`, which the Production Support and Middle Office roles and
  `Super User` have, and `TRADE_RESEND_ALLOWED=true`. It also lets them see the trades, but no orders. See
  [docs/etrm.md](docs/etrm.md#sending-a-refused-trade-again).
- **Fill price** — A fill above a Buy order's limit, or below a Sell order's, is refused. If the desk did agree
  to it, amend the order's price first; someone else then records the fill.
- **On by default** — `API_ENFORCE_ENTITLEMENTS=false` switches role checks off for development. The rules for
  AI agents, for entering and filling, and for fill prices still apply.
- **Pipeline integration** — Optional pre-check before trade execution
- **Event-driven** — Forward propagation graph for permission change events

### Static Data Administration
- **API ingestion** — Fetch counterparty data from external APIs
- **Data cleansing** — Regex-based validation and field mapping
- **SQLite storage** — Local database for reference data

### Notifications
- **Jinja2 templates** — HTML email rendering for trade events
- **SMTP delivery** — Configurable mail server via environment variables

## Quick Start

```bash
# 1. Install uv (if not already installed)
curl -LsSf https://astral.sh/uv/install.sh | sh

# 2. Clone the repository
git clone https://github.com/sijkelly/hgraph_platform_tools.git
cd hgraph_platform_tools

# 3. Clone the hg_oap fork next to this repo (pyproject.toml installs it from ../hg_oap)
git clone -b platform-tools-extensions https://github.com/sijkelly/hg_oap.git ../hg_oap

# 4. Create virtual environment with Python 3.12
uv venv --python 3.12 .venv

# 5. Install the project with all dependencies
uv pip install -e ".[dev]"

# 6. Verify installation
uv run pytest tests/ -q
```

## Docker

The image runs the OMS API as a non-root user and keeps all its state (order log, bookings, static data,
entitlements, booked trade files) in `/data`. It needs the `hg_oap` fork checked out next to this repository,
as in the setup above.

It does not start until `.env` says how people sign in: `AUTH_MODE=oidc` and the `OIDC_*` settings
([Signing people in](docs/sign-in.md)). To try it on your own computer without sign-in, put `LOCAL_DEMO=true` there
instead.

```bash
# Build and start the API on http://localhost:8000, with its data in a named volume
docker compose up --build -d

# Optional: load the demo data with the API stopped, then start it again.
# Do this once: every run adds another set of sample orders.
docker compose stop api
docker compose run --rm api python /app/scripts/seed_demo_data.py --db-dir /data
docker compose up -d
```

Without the demo data nobody has a role yet, and there are no counterparties or credit limits. Set them up from
one file, as described in [Setting up a new customer](docs/new-customer.md). At least two people are needed to take
an order from entry to fill. `hgraph-tools customer status` says what is still missing.

Settings are read from `.env` if there is one (see `.env.example`), for example `AUTH_MODE=oidc` or
`TRADE_KAFKA_TOPIC`. Without compose:

```bash
docker build --build-context hg_oap=../hg_oap -t hgraph-oms .
docker run -p 127.0.0.1:8000:8000 -e LOCAL_DEMO=true -v oms-data:/data hgraph-oms
```

To run it with PostgreSQL for all order, reference and entitlement data:

```bash
POSTGRES_PASSWORD=choose-one docker compose -f compose.yaml -f compose.postgres.yaml up --build -d
```

To also run a Kafka broker and publish every booked trade to it (topic `trades.booked`, or `TRADE_KAFKA_TOPIC`),
add `compose.kafka.yaml`. It works with or without the PostgreSQL file. It is a single unsecured broker for
local use, not a production setup.

```bash
export POSTGRES_PASSWORD=choose-one
export COMPOSE_FILE=compose.yaml:compose.postgres.yaml:compose.kafka.yaml   # used by every command below
docker compose up --build -d

# Watch booked trades arrive (Ctrl-C to stop)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic trades.booked --from-beginning
```

Pass the same set of compose files to every command (`stop`, `run`, `logs`, `down`), or set `COMPOSE_FILE` as
above; otherwise compose starts the API without the database or the broker.

The image is built for `linux/amd64`, because hgraph publishes Linux wheels for x86-64 only; on Apple Silicon
it runs under emulation. Other commands run the same way, e.g. `docker run --rm hgraph-oms hgraph-tools --help`.

### Backups

`hgraph-tools backup create` writes the whole deployment to one file while the API runs, and `backup restore` puts it
back on either kind of database. See [Backing up and restoring a deployment](docs/backup.md).

### Demo

`scripts/demo/run.sh --fresh` starts a scripted demo with made-up data: the platform, its front end, a Kafka
broker, and a page that plays the client inbox and the ETRM. See [scripts/demo/README.md](scripts/demo/README.md).

## CLI

The project provides a unified CLI via `hgraph-tools`:

```bash
# Trade booking
hgraph-tools book --input_file trade.json --output_dir output/
hgraph-tools book --input_dir trades/ --output_dir output/ --fail-fast

# Entitlements management
hgraph-tools entitlements update trader1 Trader
hgraph-tools entitlements query trader1
hgraph-tools entitlements check trader1 execute_trade
hgraph-tools entitlements update ai-agent "AI Agent"
hgraph-tools entitlements list
hgraph-tools entitlements remove trader1

# Setting up a customer (docs/new-customer.md)
hgraph-tools customer example > customer.json
hgraph-tools customer setup --file customer.json --check
hgraph-tools customer setup --file customer.json
hgraph-tools customer status
hgraph-tools prices set "Henry Hub" 4.05

# Backing up and restoring a deployment (docs/backup.md)
hgraph-tools backup create --to backups/ --keep 30
hgraph-tools backup verify backups/oms-20270104T180000Z.tar.gz
hgraph-tools backup restore backups/oms-20270104T180000Z.tar.gz

# Static data
hgraph-tools static-admin --init-db --db-path static_data.db
hgraph-tools static-admin --fetch --api-url http://example.com/api

# Notifications
hgraph-tools notify --file trade.json

# Parse FpML XSD schema
hgraph-tools parse-xsd --xsd path/to/fpml.xsd --output output.json

# Check a product list
hgraph-tools products --file products.json

# OMS API (REST + WebSocket) for the hgraph_oms_ui front end
hgraph-tools serve --port 8000 --db-dir ./data/

# Kafka subscribers for static data
hgraph-tools party-subscribe --db-path party_data.db
hgraph-tools portfolio-subscribe --db-path portfolio_data.db
hgraph-tools credit-subscribe --db-path credit_data.db
```

## Project Structure

```
hgraph_platform_tools/
├── cli.py                              # Unified CLI entry point
├── secure_config.py                    # Centralised env-var configuration
├── pyproject.toml                      # PEP 621 project metadata (uv/hatch)
│
├── hgraph_trade/                       # Core trade processing
│   ├── logging_config/                 # Centralised logging setup
│   ├── hgraph_trade_booker/            # Booking pipeline
│   ├── hgraph_trade_model/             # FpML-like trade model builders
│   ├── hgraph_trade_mapping/           # Field & instrument mappings
│   └── fpml_xsd_reference_files/       # XSD parser and reference data
│
├── hgraph_api/                         # FastAPI OMS service (REST + WebSocket)
├── hgraph_oms/                         # Order core: state machine, pre-trade checks, hgraph order book, engine
├── hgraph_sign_in/                     # Company sign-on, shared with our other products
├── hgraph_admin/                       # Setting up a customer and checking a deployment is ready
├── hgraph_oap_adapter/                 # Adapters between hg_oap domain objects and the pipeline
├── hgraph_entitlements/                # Role-based access control
├── hgraph_notification/                # Email notifications (Jinja2 + SMTP)
├── hgraph_static_admin/                # Static reference data (SQLite stores + Kafka subscribers)
├── scripts/                            # Demo data seeding
│
└── tests/                              # pytest suite (mirrors source layout)
```

## Development

### Dependencies

Core dependencies are minimal. Optional groups can be installed separately:

```bash
uv pip install -e ".[messaging]"      # Kafka
uv pip install -e ".[notification]"   # Jinja2 email templates
uv pip install -e ".[database]"       # MongoDB
uv pip install -e ".[web]"            # HTTP requests
uv pip install -e ".[api]"            # FastAPI service
uv pip install -e ".[claude]"         # Claude as the AI model (other models need nothing extra)
uv pip install -e ".[ai]"             # MCP server for AI agents
uv pip install -e ".[postgres]"       # PostgreSQL for the order core (DATABASE_URL)
uv pip install -e ".[oap]"            # hg_oap domain library (from ../hg_oap)
uv pip install -e ".[test]"           # pytest, mypy, black, coverage
uv pip install -e ".[dev]"            # Everything
```

### Testing

Tests use pytest with function-based style and `@pytest.mark.parametrize`:

```bash
# Run all tests
uv run pytest tests/ -q

# Run with coverage
uv run pytest tests/ --cov --cov-report=term-missing

# Run a single test file
uv run pytest tests/hgraph_trade/hgraph_trade_booker/test_pipeline_result.py -v
```

### Code Quality

```bash
# Format with Black (120-char line length)
uv run black .

# Type checking
uv run mypy .
```

The same three checks (Black, mypy, pytest) run in GitHub Actions on every pull request
(`.github/workflows/ci.yml`).

### Configuration

All configurable values are loaded from environment variables via `secure_config.py`.
For local development, create a `.env` file in the project root:

```env
SMTP_HOST=smtp.example.com
SMTP_PORT=587
KAFKA_BOOTSTRAP_SERVERS=localhost:9092  # any other broker needs sign-in: docs/kafka.md
MESSAGE_SENDER_ID=hgraph_platform
MESSAGE_TARGET_ID=booking_system
```

## Conventions

This project follows the coding standards of the upstream [hgraph](https://github.com/hhenson/hgraph) core repository:

- **Python 3.12** — aligned with hgraph core
- **uv** for dependency management
- **Black** formatter (line-length 120, target py312)
- **`__all__` tuples** in every module to control the public API
- **reStructuredText docstrings** (`:param:`, `:returns:`, `:raises:`)
- **pytest function-based tests** (not class-based) with `@pytest.mark.parametrize`
- **Test directory mirrors source** layout

See [CLAUDE.md](CLAUDE.md) for a quick-start AI/developer reference.
