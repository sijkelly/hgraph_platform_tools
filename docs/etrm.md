# Sending trades to the ETRM

Booked trades can go to the ETRM as **deal requests** that already use the customer's own ETRM names. Something on the
ETRM side turns each request into a deal and answers with the deal number.

**This has never been run against a real ETRM.** It is tested against a stand-in that follows the rules on this page.
The request format is our own and the same for every ETRM. The ETRM side has to be set up with the customer.

```
fill → booked trade → deal request → [customer's ETRM side] → ETRM deal
                      this platform   a script or import mapping
```

## Which ETRMs

Nothing here is written for one ETRM. The names, the address and the way of answering all come from the customer. This
is what could be found in public on 2026-12-30 about how each takes trades in; the OpenLink line is from people who
have worked with it. No vendor's trade format was found, so ask the customer how theirs takes trades today.

| ETRM | How it takes trades | Entries of the mapping file in its terms |
|---|---|---|
| OpenLink | Customers' own gateways, Kafka consumers and mapping layers take FIX, XML and JSON | `template` is the deal template, `instrument` the holding instrument, `our_party` and `counterparties` business units, `extra_fields` tran info fields |
| [Aspect](https://iongroup.com/products/commodities/aspect/) | Hosted by ION only, with exchange connections. [An integrator](https://6b.energy/services/interoperability-and-integration/energy-trading-and-risk-management-etrm-system-integration/aspect-ctrm-integration) describes REST APIs, SFTP and FIX; ION's page does not | Ask |
| [TriplePoint](https://iongroup.com/products/commodities/triplepoint/) | Creates deals from CME, ICE and Trayport (TriplePoint Xchange), and has productised adapters (Integration Services) | Ask |
| [Allegro](https://iongroup.com/products/commodities/allegro/) | Straight-through processing, and connections to exchanges and outside systems | Ask |
| [Symphony](https://amphora.net/product/symphony/) | [API-based integration](https://amphora.net/technology) | Ask |
| [Orchestrade](https://www.orchestrade.com/technology/) | REST, C# and Python APIs, and JSON, XML, FpML and FIX | Ask |

An ETRM the vendor hosts, such as Aspect, may not reach a customer's Kafka. HTTP, or a small mapping layer at the
customer that calls the ETRM's own API, is then the likely way in.

## Settings

| Setting | What to put |
|---|---|
| `ETRM_MAPPING_FILE` | A JSON file with the customer's ETRM names. This switches deal requests on |
| `ETRM_URL` | The address that takes deal requests. Use `https` outside a private network |
| `ETRM_TOKEN` | Sent as a bearer token, if the address needs one |
| `TRADE_KAFKA_TOPIC` | Instead of `ETRM_URL`: put the same requests on this topic |
| `TRADE_REPLY_KAFKA_TOPIC` | With `TRADE_KAFKA_TOPIC`: the topic the ETRM side answers on |
| `FIRM_POSITION_KAFKA_TOPIC` | The topic [the firm's position](#the-firms-position) in exchange contracts arrives on |
| `FIRM_LIMITS_KAFKA_TOPIC` | The topic [the firm's limits](#the-firms-limits) on that position arrive on |

Most customers already have something that consumes trades and maps them to their ETRM's templates: the
vendor's own gateway, a Kafka consumer or a mapping layer of their own. Use whichever of the two it takes.

Kafka itself only confirms that a message reached the topic. Without `TRADE_REPLY_KAFKA_TOPIC`, a deal the ETRM later
refuses still shows as `Sent` here and nobody is told.

Trades already booked but not yet sent anywhere are sent as soon as this is switched on.

A customer who changes deals only in the ETRM sets `TRADE_CORRECT_ALLOWED=false`, `TRADE_CANCEL_ALLOWED=false` or both.
Such a change is then refused here, unless the trade could not be booked or the ETRM rejected it.

## The mapping file

Copy [etrm-mapping.example.json](etrm-mapping.example.json); every name in it is made up. The real file names
the customer's counterparties, so **keep it out of this repository**.

| Entry | What it holds |
|---|---|
| `deal_status` | The status deals are given: normally `Validated` |
| `our_party` | Our side of every deal |
| `counterparties` | Counterparty symbol → its name in the ETRM |
| `portfolios` | Portfolio → the ETRM portfolio. `PORTFOLIO/BOOK` wins over `PORTFOLIO` where one book goes elsewhere |
| `products` | A product's `commodity_reference` → the deal template or trade type to book, and the price index. Peak and off-peak power add `/peak` or `/off-peak` to it, and a product with a `pricing` adds that last: `/average`, `/last-day` or `/penultimate-day`. An option over the counter ends in `/option`, after those, and a physical deal in `/physical`, or `/physical-index` if it is priced against an index. A basis swap ends in `/basis`, and also needs the other index as `basis_index` |
| `futures` | Exchange and contract code of each future, such as `NYMEX NG` → the instrument it is booked on. A listed option adds `/option`: `NYMEX LN/option`. Only needed for these |
| `delivery_points` | Each physical product's `delivery_point` → the ETRM's location. Only needed for these |
| `units` | `MMBtu`, `MWh`, `MW`, `bbl` → the ETRM's units |
| `traders` | User ID → the ETRM trader. Leave it out to send no trader |
| `extra_fields` | Extra fields to fill on the deal → one of `tradeId`, `version`, `portfolio`, `book`, `trader`, `changeReason`, `executedAt`, `exchange` |

Nothing is guessed. A trade that needs a name the file does not have stays `Pending`, says which name is missing,
and does not hold up other trades. The file is read again for each trade, so adding the name is enough: the trade goes
within a minute or so, without a restart. `hgraph-tools customer status` lists missing names before a trade finds them.

## What the ETRM side must do

It receives one JSON object per request, by HTTP `POST` or as a Kafka message keyed by `reference`:

```json
{
  "requestVersion": "1",
  "action": "new",
  "reference": "ORD-1A2B3C4D-F1",
  "version": 1,
  "changeReason": "",
  "dealStatus": "Validated",
  "template": "OMS NG FIXED FLOAT SWAP",
  "tradeDate": "2026-11-13",
  "executedAt": "2026-11-13T14:30:00+00:00",
  "exchange": "NYMEX",
  "ourParty": "OURCO TRADING BU",
  "counterparty": "ACME ENERGY BU",
  "portfolio": "US GAS FINANCIAL",
  "trader": "TRADER ONE",
  "buySell": "Buy",
  "startDate": "2027-01-01",
  "endDate": "2027-01-31",
  "index": "NG_NYMEX",
  "fixedPrice": 3.4,
  "currency": "USD",
  "priceUnit": "MMBTU",
  "quantity": 20000.0,
  "quantityUnit": "MMBTU",
  "quantityFrequency": "Term",
  "totalQuantity": 20000.0,
  "totalQuantityUnit": "MMBTU",
  "extraFields": {"OMS Trade ID": "ORD-1A2B3C4D-F1", "OMS Version": "1", "OMS Book": "GAS-BOOK-1"}
}
```

This one is a fixed-for-floating swap. The buyer pays `fixedPrice` and receives `index`. `quantity` is per
`quantityFrequency` (`Term` for the whole period, `PerMonth`, `PerCalendarDay` or `PerHour`), and `totalQuantity` is
the whole period. Prices can be negative.

A basis swap has `basisIndex` and `differential` in place of `fixedPrice`: the buyer pays `basisIndex` plus the
differential and receives `index`.

The dates need not be whole months. A `PerMonth` quantity then counts for part of a month by its days, and
`totalQuantity` is worked out that way.

Peak and off-peak power also has `settlementPeriods`, and `PerHour` then means each of those hours:

```json
{"loadType": "Peak", "peakHours": "07:00-23:00", "peakHolidays": "NERC", "timeZone": "America/New_York"}
```

`loadType` is `Peak` or `OffPeak`; off-peak is every hour that is not peak. Peak is on weekdays only. An empty
`peakHolidays` means that holidays make no difference.

A product with a `pricing` sends it, to say what each month settles against:

| `pricing` | Each month settles against |
|---|---|
| `average` | The average of the index's daily prices over the month |
| `last-day` | A bullet: its price on the last trading day of the month's futures contract |
| `penultimate-day` | A bullet: its price on the trading day before that |

Without it, the template decides.

A strip whose volume or price is not the same in every month also has `months`, one entry for each month of the period.
**Book from these.** `quantity` and `fixedPrice` above are then only averages, and a deal booked from them would be wrong
in every month:

```json
"months": [
  {"month": "2027-01", "quantity": 10000.0, "totalQuantity": 10000.0, "price": 70.5},
  {"month": "2027-02", "quantity": 15000.0, "totalQuantity": 15000.0, "price": 70.1}
]
```

A month's `quantity` is in `quantityUnit`, per `quantityFrequency` (`Term` is that month's total), and can be zero. Refuse
the request if the ETRM side cannot book deals that vary by month.

An exchange future has these instead of `template`, `startDate`, `endDate`, `index`, `fixedPrice` and the three
`quantity` fields:

```json
{
  "instrument": "NG FUTURE NYMEX",
  "contractMonth": "2027-01",
  "lots": 5,
  "price": 3.4
}
```

`instrument` is one name for every month, so the ETRM side finds the contract from it and `contractMonth`.
`totalQuantity` is the lots in the price unit, and `counterparty` is the clearing broker.

An option says so with `optionType`, and has these in place of `fixedPrice` or `price`:

```json
{
  "optionType": "Call",
  "exerciseStyle": "European",
  "strike": 4.0,
  "premium": 0.25,
  "totalPremium": 12500.0
}
```

`optionType` is `Call` or `Put`, and `buySell` is our side of the option. `premium` is per `priceUnit` and the buyer
pays it. An option listed on an exchange otherwise looks like a future, with `instrument`, `contractMonth` and `lots`.
One over the counter looks like a swap, with `template`, `index`, dates and `quantity`; in its `months`, `price` is that
month's premium, and every month has the same strike. No expiry date is sent: the ETRM side finds it from the contract
month and the instrument or template.

A physical deal has `deliveryPoint`, the ETRM's name for where it is delivered, and `deliveryTerms` if the product
list states them. Its `buySell` is `Buy` if we take delivery. At a fixed price it has `fixedPrice` and no `index`. Priced
against an index, it has these instead of `fixedPrice`:

```json
{"index": "NG_HH_GD", "differential": -0.05}
```

The buyer then pays the index plus `differential`, which can be zero or less. In `months`, `price` is that month's
fixed price or differential. Nominations, scheduling and what was in fact delivered stay in the ETRM.

`tradeDate` is the date in UTC, which late in a US trading day is tomorrow's. Where the business day matters, work it
out from `executedAt`, when the fill was recorded here, and `exchange`, the one whose price the product settles
against. `exchange` is empty if the product list does not give one.

1. **Keep `reference` and `version` on the deal**, where they can be searched.
2. **Ignore repeats.** A request can arrive twice. If the deal already has that version or a later one, change nothing
   and answer with its deal number again.
3. **`new`** books a deal from `template`, or on `instrument` for a future or listed option. The first one a deal gets is not always version 1.
4. **`amend`** finds the deal by `reference` and changes it. Only quantity, price, portfolio or book can differ, but the
   full terms are sent, `months` included.
5. **`cancel`** finds the deal by `reference` and cancels it.
6. **Refuse, never guess**, if there is no such deal, or someone has changed it in the ETRM since.

### Answering over HTTP

| Answer | Meaning here |
|---|---|
| `200` with `{"dealNumber": "100001"}` | Booked. The deal number is kept with the trade (`delivery_detail`) |
| `400`, `409` or `422` with `{"error": "why"}` | This deal is refused. It stays `Pending` with the reason and is tried again; others go on |
| Anything else, or no answer in 30 seconds | The ETRM is not working. Everything waits, in order, and is tried again |

A `200` with no deal number does not count as booked.

### Answering over Kafka

One JSON message on `TRADE_REPLY_KAFKA_TOPIC` for every request, once the ETRM has booked or refused it:

```json
{"reference": "ORD-1A2B3C4D-F1", "version": 1, "status": "acknowledged", "dealNumber": "100001"}
{"reference": "ORD-1A2B3C4D-F1", "version": 1, "status": "rejected", "error": "No template OMS NG FIXED FLOAT SWAP"}
```

| What happens | What this platform does |
|---|---|
| `acknowledged` | Keeps the deal number (`deal_number`) and shows the trade as `Acknowledged` |
| `rejected` | Shows it as `Rejected` with the reason (`reply_detail`) and raises an alert. It is not sent again unless someone asks for that |
| No answer in five minutes | Raises an alert. The trade may or may not be booked |
| `rejected`, then `acknowledged` | Counts as booked: someone put it right and processed it again |
| `acknowledged`, then `rejected` | Still counts as booked: only a repeat can have been refused |
| `acknowledged` again with another deal number | Keeps the first, and says on the trade that it may be booked twice |
| An answer that cannot be read, or is for a trade not here | Logged and passed over. The trade itself stays unanswered |

A refused trade is put right on the ETRM side, usually by application support: add what is missing, process the
request again and answer again. If it should not be booked at all, cancel it here. The ETRM never had it, so refusing the
cancellation as well settles it.

Each customer needs their own topics.

### Sending a refused trade again

Where the ETRM side keeps no copy it can process again, `TRADE_RESEND_ALLOWED=true` lets support send one from here:

```bash
curl -X POST http://localhost:8000/api/v1/trades/ORD-1A2B3C4D-F1/resend -H "X-User-Id: support1" \
    -H "Content-Type: application/json" -d '{"reason": "Template added", "not_in_etrm": true}'
```

It needs `resend_trade`, which the Production Support and Middle Office roles have. So that it cannot book a deal twice:

- **It keeps its `reference` and `version`.** This rests on rule 2 above: if the ETRM side has booked it since, it must
  change nothing and answer with the deal number. **Test that before switching this on**: process a refused request
  there, then send it again from here, and check there is one deal.
- Only a trade the ETRM refused is sent. One it has booked, or has not answered for, is not.
- Asking twice sends it once. It cannot be asked for again until the ETRM has refused it again.
- `not_in_etrm` is the person's word that nobody has booked it there by hand, without our reference. Nothing here can
  check that.

If a correction was refused as well, both go, in order. `GET /api/v1/trades/{trade_id}/resends` says who asked, when and
why. This is for answers over Kafka. Over HTTP a refused trade is already tried again by itself.

## The firm's position

An exchange's position limit covers the whole firm, and this platform only knows its own trades. With
`FIRM_POSITION_KAFKA_TOPIC` set, the ETRM side sends everything the firm holds in futures and listed options, and the
position limit check counts it. Send the whole position each time, every few minutes or whenever it changes:

```json
{
  "asOf": "2027-01-04T15:30:00Z",
  "positions": [
    {"instrument": "NG FUTURE NYMEX", "contractMonth": "2027-02", "lots": 40},
    {"instrument": "NG EUROPEAN OPTION NYMEX", "contractMonth": "2027-02", "optionType": "Call", "strike": 4, "lots": -5}
  ]
}
```

- `lots` is above zero if the firm has bought and below if it has sold. Several rows for one contract, such as one for
  each portfolio, are added up. A contract that is left out is taken as not held.
- `instrument` is the name in the mapping file's `futures`, or `NYMEX NG` and `NYMEX LN/option` without a mapping file.
  Contracts that are not in the product list are not counted.
- **`asOf` must mean "has every deal booked up to this time", and trades made here must be in it.** They are taken out
  again, going by which ones the ETRM had acknowledged by then, so that none counts twice. That is why this needs
  `ETRM_URL` or `TRADE_REPLY_KAFKA_TOPIC`.
- If the ETRM refuses a trade and someone books it there by hand, answer `acknowledged` for it. Otherwise it counts twice.
- A trade booked just before `asOf` whose answer arrives just after it counts twice until the next report.
- A report that cannot be read, or is no newer than the last, is passed over whole and the last one stands. Until
  the first arrives, orders for futures and listed options are refused.

## The firm's limits

With `FIRM_LIMITS_KAFKA_TOPIC` set, the firm sends the limits on that position as well, from the ETRM or from whichever
system holds them. Send all of them each time one changes:

```json
{
  "asOf": "2027-01-04T07:00:00Z",
  "limits": [
    {"instrument": "NG FUTURE NYMEX", "spotMonth": 2000, "singleMonth": 6000, "allMonths": 12000,
     "spotMonthFrom": {"2027-02": "2027-01-22"}}
  ]
}
```

- They replace every limit in the product list. A contract that is left out has no limit, so its orders are refused.
- Give one or more of the three limits, in lots. A limit of 0 stops the desk adding to a position.
- `spotMonthFrom` is the day each month's spot limit starts. Left out, the product list's days are used, and without
  those the spot limit always applies.
- A mini or an option that counts towards a future's limit must not have its own.
- Names, times and messages that cannot be read work as they do for the position.
- They apply to the next order entered, made bigger or accepted. Trades already made are not touched.

## Trying it without the ETRM

`scripts/etrm_stand_in.py` follows these rules, and nothing more. It is not the ETRM and checks no names.

```bash
uv run python scripts/etrm_stand_in.py --port 8095
# in another window
ETRM_MAPPING_FILE=docs/etrm-mapping.example.json ETRM_URL=http://127.0.0.1:8095/ \
    uv run hgraph-tools serve --port 8000 --db-dir ./data/
curl http://127.0.0.1:8095/    # the deals it holds
```

## Known limits

- Only fixed-for-floating swaps, exchange futures, options on either and physical deals at one delivery point.
- An option's premium has no payment date, and its exercise or expiry is not followed here.
- Over HTTP, a trade the ETRM refuses cannot be dropped by cancelling it here, because its cancellation waits behind
  it. Put right what the ETRM refused, and both go through. Over Kafka it can.
- Nothing compares deals in the ETRM with trades here afterwards.
