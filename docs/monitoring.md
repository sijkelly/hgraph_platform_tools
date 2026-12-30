# Monitoring a deployment

| Where | Who can see it | What it says |
|---|---|---|
| `GET /api/v1/health` | Anyone | `200` if orders can be taken, `503` if not, and which part is failing |
| `GET /api/v1/health/live` | Anyone | `200` if the API process answers at all |
| `GET /api/v1/status` | Any role that can read, and Production Support | Why something is failing, and what needs attention, in words |
| `GET /metrics` | A monitoring system with `METRICS_TOKEN` | The same as numbers, in the Prometheus format |

`/api/v1/health` sends a message through the order engine and waits for it to come out, and checks that the
order database would take a write. On PostgreSQL it also checks that the engine still holds the lock that keeps a
second engine out. The Docker image uses it as its health check. Use it to decide whether to alert, and
`/health/live` to decide whether to restart the process.

None of these name an order, a trade or a counterparty.

## Connecting a monitoring system

1. Set `METRICS_TOKEN` to a long random value, for example from `openssl rand -hex 32`. Without it `/metrics` is
   switched off.
2. Have the monitoring system fetch `/metrics` with the header `Authorization: Bearer <the token>`. For
   Prometheus, start from [monitoring/prometheus.yml](../monitoring/prometheus.yml). Datadog, Grafana Cloud and others can read the same
   format.
3. Use [monitoring/alerts.yml](../monitoring/alerts.yml) for the alerts below, and connect Alertmanager to whoever is on call.

## What each alert means

| Alert | What to do |
|---|---|
| `OmsNotAnswering` | The API is down or cannot be reached. Look at its log, then restart it. Orders are kept in the database |
| `OmsNotWorking` | See `/api/v1/status` for why. The API tries to start a stopped engine every 30 seconds. If the database is at fault, that comes first |
| `OmsFiguresMissing` | The API is up but could not read its own figures. The reason is in its log |
| `OmsTradesNotBooked` | The Trades screen gives the reason. Correct or cancel the trade, or fix the cause and restart the API, which tries again |
| `OmsTradesStuck` | One trade cannot be sent as it is. `delivery_detail` at `/api/v1/trades?undelivered=true` says why. Others still go |
| `OmsTradesWaiting` | The broker is probably down. Trades are kept and sent when it is back |
| `OmsTradesRejected` | The ETRM refused a trade it was sent. `/api/v1/trades?unconfirmed=true` gives the trade and the reason (`reply_detail`). Put it right on the ETRM side and process it again there, or [send it again from here](etrm.md#sending-a-refused-trade-again) if that is switched on. If it is not wanted, cancel the trade here |
| `OmsTradesUnanswered` | A trade was sent and the ETRM side has said nothing. It may or may not be booked: look there for its reference before doing anything else |
| `OmsCreditMessagesWaiting` | As above, for the credit system's topic or the mail server |
| `OmsCreditReportOld` | The credit feed has stopped. Fills since its last report still count against limits, so orders are refused sooner, not later |
| `OmsFirmPositionMissing` | The ETRM side has not sent the firm's position yet, or it cannot be read: see the API's log. Until it has, orders for futures and listed options are refused |
| `OmsFirmLimitsMissing` | The same for the firm's position limits |
| `OmsFirmPositionOld` | The ETRM side has stopped sending it. The last one still counts, so trades made elsewhere since are missed |
| `OmsDiskLow` | Free some space. When it runs out, orders cannot be recorded and are refused |
| `OmsErrors` | Look for `ERROR` in the API's log |

A customer with no credit feed has no `oms_credit_report_age_seconds`, so `OmsCreditReportOld` stays quiet.
