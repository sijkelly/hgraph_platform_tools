# Signing in to Kafka

Credit limits, the ETRM's answers and the firm's position arrive over Kafka, and trades leave over it. The platform
believes what it reads there, so the broker has to know who is writing. A broker on another computer is only used with
sign-in and encryption: with less, the platform refuses to start.

The customer's Kafka team gives the platform an account of its own, in one of two ways:

| Setting | A user name and password | A certificate |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `broker1.example:9093,...` | The same |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | `SSL` |
| `KAFKA_SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` | |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | The account | |
| `KAFKA_SSL_CERTFILE`, `KAFKA_SSL_KEYFILE` | | PEM files of the platform's certificate and its key |
| `KAFKA_SSL_CAFILE` | The broker's certificate authority, if it is the company's own | The same |

The broker's certificate must be for the name in `KAFKA_BOOTSTRAP_SERVERS`.

## What to ask the customer's Kafka team for

Signing in only helps if the broker also limits who may write where. Ask that:

- nobody can connect without an account;
- only the credit system's account can write to the credit topics, and only the ETRM side's to its answers and to the
  firm's position and limits;
- only the platform's account can write to the topic trades are sent on, and only the ETRM side can read it.

## Trying it locally

`compose.kafka.yaml` runs one open broker in a container. It needs `LOCAL_DEMO=true`, which allows an open broker that
is not on this computer. Never set that for a customer.

Tried with Apache Kafka 3.9. Sign-in with Kerberos or OAuth, as some companies and Azure Event Hubs with Entra ID use,
is not built.
