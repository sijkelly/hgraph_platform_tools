# Sending trades to Openlink Endur

Booked trades can go to Endur as **deal requests** that already use the customer's own Endur names. Something on the
Endur side turns each request into a deal and answers with the deal number.

**This has never been run against Endur.** It is tested against a stand-in that follows the rules on this page.
The request format is our own, not one that Openlink publishes, and the Endur side has to be built with the customer.

```
fill → booked trade → deal request → [customer's Endur side] → Endur deal
                      this platform   a script or import mapping
```

## Settings

| Setting | What to put |
|---|---|
| `ENDUR_MAPPING_FILE` | A JSON file with the customer's Endur names. This switches Endur on |
| `ENDUR_URL` | The address that takes deal requests. Use `https` outside a private network |
| `ENDUR_TOKEN` | Sent as a bearer token, if the address needs one |
| `TRADE_KAFKA_TOPIC` | Instead of `ENDUR_URL`: put the same requests on this topic |
| `TRADE_REPLY_KAFKA_TOPIC` | With `TRADE_KAFKA_TOPIC`: the topic the Endur side answers on |

Most customers already have something that consumes trades and maps them to Endur templates: ION's own gateway, a
Kafka consumer or a mapping layer of their own. Use whichever of the two it takes.

Kafka itself only confirms that a message reached the topic. Without `TRADE_REPLY_KAFKA_TOPIC`, a deal Endur later
refuses still shows as `Sent` here and nobody is told.

Trades already booked but not yet sent anywhere are sent as soon as this is switched on.

A customer who changes deals only in Endur sets `TRADE_CORRECT_ALLOWED=false`, `TRADE_CANCEL_ALLOWED=false` or both.
Such a change is then refused here, unless the trade could not be booked or Endur rejected it.

## The mapping file

Copy [endur-mapping.example.json](endur-mapping.example.json); every name in it is made up. The real file names
the customer's counterparties, so **keep it out of this repository**.

| Entry | What it holds |
|---|---|
| `deal_status` | The status deals are given: normally `Validated` |
| `internal_business_unit` | Our side of every deal |
| `counterparties` | Counterparty symbol → Endur business unit |
| `portfolios` | Portfolio → Endur portfolio. `PORTFOLIO/BOOK` wins over `PORTFOLIO` where one book goes elsewhere |
| `products` | A product's `commodity_reference` → the deal template to book from, and the price index. Peak and off-peak power add `/peak` or `/off-peak` to it |
| `futures` | Exchange and contract code of each future, such as `NYMEX NG` → holding instrument. Only needed for futures |
| `units` | `MMBtu`, `MWh`, `MW`, `bbl` → Endur's units |
| `traders` | User ID → Endur trader. Leave it out to send no trader |
| `info_fields` | Extra fields to fill on the deal → one of `tradeId`, `version`, `portfolio`, `book`, `trader`, `changeReason`, `executedAt`, `exchange` |

Nothing is guessed. A trade that needs a name the file does not have stays `Pending`, says which name is missing,
and does not hold up other trades. The file is read again for each trade, so adding the name is enough: the trade goes
within a minute or so, without a restart. `hgraph-tools customer status` lists missing names before a trade finds them.

## What the Endur side must do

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
  "internalBusinessUnit": "OURCO TRADING BU",
  "externalBusinessUnit": "ACME ENERGY BU",
  "internalPortfolio": "US GAS FINANCIAL",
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
  "infoFields": {"OMS Trade ID": "ORD-1A2B3C4D-F1", "OMS Version": "1", "OMS Book": "GAS-BOOK-1"}
}
```

This one is a fixed-for-floating swap. The buyer pays `fixedPrice` and receives `index`. `quantity` is per
`quantityFrequency` (`Term` for the whole period, `PerMonth`, `PerCalendarDay` or `PerHour`), and `totalQuantity` is
the whole period. Prices can be negative.

Peak and off-peak power also has `settlementPeriods`, and `PerHour` then means each of those hours:

```json
{"loadType": "Peak", "peakHours": "07:00-23:00", "peakHolidays": "NERC", "timeZone": "America/New_York"}
```

`loadType` is `Peak` or `OffPeak`; off-peak is every hour that is not peak. Peak is on weekdays only. An empty
`peakHolidays` means that holidays make no difference.

An exchange future has these instead of `template`, `startDate`, `endDate`, `index`, `fixedPrice` and the three
`quantity` fields:

```json
{
  "holdingInstrument": "NG FUTURE NYMEX",
  "contractMonth": "2027-01",
  "lots": 5,
  "price": 3.4
}
```

`holdingInstrument` is one name for every month, so the Endur side finds the contract from it and `contractMonth`.
`totalQuantity` is the lots in the price unit, and `externalBusinessUnit` is the clearing broker.

`tradeDate` is the date in UTC, which late in a US trading day is tomorrow's. Where the business day matters, work it
out from `executedAt`, when the fill was recorded here, and `exchange`, the one whose price the product settles
against. `exchange` is empty if the product list does not give one.

1. **Keep `reference` and `version` on the deal**, where they can be searched.
2. **Ignore repeats.** A request can arrive twice. If the deal already has that version or a later one, change nothing
   and answer with its deal number again.
3. **`new`** books a deal from `template`, or on `holdingInstrument`. The first one a deal gets is not always version 1.
4. **`amend`** finds the deal by `reference` and changes it. Only quantity, price, portfolio or book can differ, but the
   full terms are sent.
5. **`cancel`** finds the deal by `reference` and cancels it.
6. **Refuse, never guess**, if there is no such deal, or someone has changed it in Endur since.

### Answering over HTTP

| Answer | Meaning here |
|---|---|
| `200` with `{"dealNumber": "100001"}` | Booked. The deal number is kept with the trade (`delivery_detail`) |
| `400`, `409` or `422` with `{"error": "why"}` | This deal is refused. It stays `Pending` with the reason and is tried again; others go on |
| Anything else, or no answer in 30 seconds | Endur is not working. Everything waits, in order, and is tried again |

A `200` with no deal number does not count as booked.

### Answering over Kafka

One JSON message on `TRADE_REPLY_KAFKA_TOPIC` for every request, once Endur has booked or refused it:

```json
{"reference": "ORD-1A2B3C4D-F1", "version": 1, "status": "acknowledged", "dealNumber": "100001"}
{"reference": "ORD-1A2B3C4D-F1", "version": 1, "status": "rejected", "error": "No template OMS NG FIXED FLOAT SWAP"}
```

| What happens | What this platform does |
|---|---|
| `acknowledged` | Keeps the deal number (`deal_number`) and shows the trade as `Acknowledged` |
| `rejected` | Shows it as `Rejected` with the reason (`reply_detail`) and raises an alert. It is not sent again |
| No answer in five minutes | Raises an alert. The trade may or may not be booked |
| `rejected`, then `acknowledged` | Counts as booked: someone put it right and processed it again |
| `acknowledged`, then `rejected` | Still counts as booked: only a repeat can have been refused |
| `acknowledged` again with another deal number | Keeps the first, and says on the trade that it may be booked twice |
| An answer that cannot be read, or is for a trade not here | Logged and passed over. The trade itself stays unanswered |

A refused trade is put right on the Endur side, usually by application support: add what is missing, process the
request again and answer again. If it should not be booked at all, cancel it here. Endur never had it, so refusing the
cancellation as well settles it.

Each customer needs their own pair of topics.

## Trying it without Endur

`scripts/endur_stand_in.py` follows these rules, and nothing more. It is not Endur and checks no names.

```bash
uv run python scripts/endur_stand_in.py --port 8095
# in another window
ENDUR_MAPPING_FILE=docs/endur-mapping.example.json ENDUR_URL=http://127.0.0.1:8095/ \
    uv run hgraph-tools serve --port 8000 --db-dir ./data/
curl http://127.0.0.1:8095/    # the deals it holds
```

## Known limits

- Only fixed-for-floating swaps and exchange futures: no options or physical deals.
- Volumes are the same in every period: no shaped volumes.
- Over HTTP, a trade Endur refuses cannot be dropped by cancelling it here, because its cancellation waits behind
  it. Put right what Endur refused, and both go through. Over Kafka it can.
- A refused trade cannot be sent again from here: the Endur side processes its own copy again.
- Nothing compares deals in Endur with trades here afterwards.
