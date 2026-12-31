# AI Helper

**Last Updated:** 2026-12-31
**Purpose:** Quick-start reference for initialising debugging/development sessions on the hgraph_platform_tools project.

---

## Project Overview

### What is hgraph_platform_tools?

Platform tooling built on top of the [hgraph](https://github.com/hhenson/hgraph) forward propagation graph framework.
Provides an order management API (``hgraph_api``), trade booking, entitlements management, static data
administration, and notification pipelines for commodity and financial trade processing.

The project consumes hgraph as a dependency and follows its coding conventions.

### Key Principles

1. Follow the coding standards of the upstream **hgraph** core repository.
2. All configuration is centralised in ``secure_config.py`` and driven by environment variables (python-dotenv).
3. Tests use **pytest function-based style** (not class-based) with ``@pytest.mark.parametrize``.
4. All modules declare an ``__all__`` tuple to control the public API.
5. Code is formatted with **Black** (line-length 120, target Python 3.12).
6. Modules import each other by full package path (``from hgraph_trade.hgraph_trade_booker.x import y``),
   never as bare sibling imports.
7. Keep business rules in **pure functions** and hgraph nodes thin. Modules whose signatures use time-series
   types (``TS[...]``, ``TSD[...]``) need a mypy override in ``pyproject.toml``; keep plain Python out of them.
8. **An AI agent never changes an order.** Agents read and draft proposals (``hgraph_api/mcp_server.py``);
   a person confirms. Do not add agent tools that submit, amend, fill or cancel, or that
   correct or cancel a booked trade. The API and the engine refuse
   the ``AI Agent`` role anything else, whatever the settings; a new write endpoint needs an entry in
   ``_WRITE_RULES`` (``middleware/auth.py``) or it is refused to everyone.
9. **No AI vendor is hard-wired.** Customers choose the model, or none. Only ``hgraph_api/services/language_model.py``
   may name a vendor or import its package, and the platform must work with no model set.
10. **Black, mypy and pytest must all pass** — CI (``.github/workflows/ci.yml``) runs them on every pull request.
11. **One purpose per pull request, small enough for a person to read.** Aim for under about 400 changed lines, not
    counting tests and ``uv.lock``; split larger work into steps that each work alone, or say in the description why
    it can't be split. Finish or close what is open before starting more: aim for no more than three open at once.
12. **Nothing per order may get slower as orders build up.** Work done for each message must not go through every
    order held; keep an index or a running figure instead, and test it against the simple full calculation.
13. **A mistake made twice gets a test, not a reminder.** ``tests/test_project_rules.py`` checks principles 4, 6, 7,
    9, 14 and the way databases are opened. Its lists of existing exceptions may only get shorter.
14. **No ETRM is hard-wired.** A customer may use any of them, so code, settings, messages and API say "ETRM". One may
    only be named in ``docs/``, and OpenLink is called that, not by its product name.
15. **Nothing is reached without the company's sign-in.** Every product signs people in through the customer's own
    provider, using ``hgraph_sign_in``. ``tests/hgraph_api/test_closed_by_default.py`` finds every endpoint and
    WebSocket and fails if one answers a stranger, or somebody without a role; never add to its lists to make it pass.
    Without sign-in (``AUTH_MODE=header``) only the same computer is answered. ``LOCAL_DEMO=true`` is for demos in a
    container on your own computer, never for a customer. Kafka is only reached through ``kafka_security.py``, which
    signs in to the broker and encrypts the connection.

Before changing hgraph nodes or the engine's wiring, read ``.claude/skills/hgraph-nodes/SKILL.md``.

---

## First Time Setup

```bash
# 1. Install uv (if not already installed)
curl -LsSf https://astral.sh/uv/install.sh | sh

# 2. Clone the hg_oap fork next to this repo (pyproject.toml installs it from ../hg_oap)
git clone -b platform-tools-extensions https://github.com/sijkelly/hg_oap.git ../hg_oap

# 3. Create virtual environment with Python 3.12
uv venv --python 3.12 .venv

# 4. Install the project with all dependencies (including dev/test)
uv pip install -e ".[dev]"

# 5. Verify installation
uv run pytest tests/ -q
```

### Upstream dependencies

- **hgraph** comes from PyPI, pinned to the C++-backed 0.9 line (``>=0.9.44,<0.10``); ``uv.lock`` pins the
  exact release the Docker image is built with.
- **hg-oap** comes from a fork, **not PyPI**: ``sijkelly/hg_oap`` branch ``platform-tools-extensions``
  (upstream ``hhenson/hg_oap`` plus the parties, credit, regulatory, swap/swaption and sales-order modules).
  ``[tool.uv.sources]`` installs it from the sibling ``../hg_oap`` clone; CI checks it out there, and the Docker
  build takes it as the ``hg_oap`` build context.

### Automated checks (``.github/workflows/``)

| Workflow | When | What |
|----------|------|------|
| ``ci.yml`` | push to ``main``, every PR | Black, mypy, pytest (SQLite and PostgreSQL); builds and smoke-tests the image |
| ``security.yml`` | push to ``main``, every PR, daily 05:37 UTC | Looks for known vulnerabilities in the packages ``uv.lock`` pins (``pip-audit``) and in our code (CodeQL; findings under the repository's Security tab) |
| ``upstream-check.yml`` | daily 06:17 UTC, manual | Runs the platform tests, mypy and hg_oap's tests on the newest hgraph the pin allows, new or not. Red → issue labelled ``upstream-break`` naming the release that broke them. Green on a Monday → PR ``automation/upstream-upgrade``, whose CI starts once a person presses "Approve workflows to run". Also tests the newest release outside the pin and reports it as an issue labelled ``upstream-outside-pin`` |
| ``hg-oap-fork-check.yml`` | daily 06:47 UTC, manual | Rebases ``platform-tools-extensions`` onto ``hhenson/hg_oap`` main (never pushes) and runs both test suites on the hgraph version in ``uv.lock``. Conflict or red → issue labelled ``hg-oap-fork``. New upstream commits that pass → issue labelled ``hg-oap-fork-ready``, Mondays only |

Each problem is reported once: its issue is then updated silently until the problem changes, and closed when it is
fixed. A pull request that changes these checks runs them without reporting anything.

Run one by hand: ``gh workflow run upstream-check.yml``.

---

## Testing

The order core's stores (``hgraph_oms``) are written against ``hgraph_oms.db.Database`` with ``?`` placeholders.
The reference-data and entitlement stores open connections with ``hgraph_oms.db.connect``, never
``sqlite3.connect``, and keep their SQL to what both SQLite and PostgreSQL accept. Tests that take the ``oms_db`` fixture run on SQLite and, when ``TEST_POSTGRES_URL``
is set (CI sets it), on PostgreSQL as well. ``test_keycloak.py`` signs in with a real provider when
``TEST_KEYCLOAK_URL`` is set (CI sets it).

Tests live in ``tests/`` and mirror the source directory structure:

| Source Location | Test Location |
|-----------------|---------------|
| ``hgraph_trade/hgraph_trade_booker/`` | ``tests/hgraph_trade/hgraph_trade_booker/`` |
| ``hgraph_trade/hgraph_trade_model/`` | ``tests/hgraph_trade/hgraph_trade_model/`` |
| ``hgraph_trade/hgraph_trade_mapping/`` | ``tests/hgraph_trade/hgraph_trade_mapping/`` |
| ``hgraph_entitlements/`` | ``tests/hgraph_entitlements/`` |
| ``hgraph_api/`` | ``tests/hgraph_api/`` |
| ``hgraph_oms/`` | ``tests/hgraph_oms/`` |
| ``hgraph_admin/`` | ``tests/hgraph_admin/`` |
| ``hgraph_sign_in/`` | ``tests/hgraph_sign_in/`` |
| ``hgraph_oap_adapter/`` | ``tests/hgraph_oap_adapter/`` |
| ``hgraph_static_admin/`` | ``tests/hgraph_static_admin/`` |
| ``scripts/demo/`` | ``tests/scripts/demo/`` |
| The rules in this file | ``tests/test_project_rules.py`` |

```bash
# Run all tests
uv run pytest tests/ -q

# Run with coverage
uv run pytest tests/ --cov --cov-report=term-missing

# Run a single test file
uv run pytest tests/hgraph_trade/hgraph_trade_booker/test_pipeline_result.py -v
```

### Test Style Guidelines

Tests follow the pytest function-based style (not class-based):

```python
import pytest

def test_simple_case():
    assert some_function() == expected

@pytest.mark.parametrize("input_val,expected", [
    (1, 2),
    (2, 4),
])
def test_parameterized(input_val, expected):
    assert double(input_val) == expected
```

---

## Project Structure

```
hgraph_platform_tools/
├── cli.py                              # Unified CLI entry point (hgraph-tools)
├── secure_config.py                    # Centralised env-var config
├── pyproject.toml                      # PEP 621 project metadata (uv/hatch)
├── Dockerfile, compose.yaml            # Container image for the API (needs ../hg_oap as a build context)
├── compose.postgres.yaml, compose.kafka.yaml  # Optional PostgreSQL and Kafka broker for the above
├── CLAUDE.md                           # This file
├── .claude/skills/hgraph-nodes/        # Guide to writing hgraph nodes here, adapted from hgraph's own
│
├── hgraph_trade/                       # Core trade processing
│   ├── logging_config/                 # Centralised logging setup
│   ├── hgraph_trade_booker/            # Booking pipeline
│   │   ├── main.py                     # Pipeline entry point
│   │   ├── trade_loader.py             # Load & validate trades
│   │   ├── trade_mapper.py             # Map trades to FpML model
│   │   ├── trade_booker.py             # Write trades to output
│   │   ├── kafka_sender.py             # Send to Kafka with retry
│   │   ├── kafka_security.py           # Where the broker is and how to sign in to it (docs/kafka.md)
│   │   ├── message_wrapper.py          # Add headers/footers/checksums
│   │   ├── decomposition.py            # Split complex trades
│   │   ├── pipeline_result.py          # Structured result objects
│   │   └── utils.py                    # File/directory helpers
│   ├── hgraph_trade_model/             # FpML-like trade builders
│   │   ├── swap.py, option.py, forward.py, future.py
│   │   ├── physical.py, swaption.py, fx.py, cash.py
│   │   ├── trade_header.py, trade_footer.py
│   │   └── __init__.py                 # Re-exports all creators
│   ├── hgraph_trade_mapping/           # Field & instrument mappings
│   └── fpml_xsd_reference_files/       # XSD parser and reference data
│
├── hgraph_api/                         # FastAPI OMS service
│   ├── app.py                          # Application factory
│   ├── routers/                        # orders, overrides, proposals, price_requests, positions, credit, credit_room, parties, portfolios, entitlements, settings, health
│   ├── services/                       # Order engine access, order_rules.py (reads orders without AI), language_model.py
│   ├── websockets/                     # Live order and credit feeds
│   ├── mcp_server.py                   # MCP tools for AI agents (read + propose only)
│   ├── client_auth.py                  # Bearer-token sign-in for API clients (MCP server)
│   ├── services/trade_delivery.py      # Settings -> where booked trades are sent
│   ├── services/tokens.py              # Settings -> how the API signs people in
│   ├── services/monitoring.py          # Health checks, status figures and /metrics (docs/monitoring.md)
│   ├── services/tenancy.py             # TENANT_ID: one deployment per customer, schema per tenant
│   ├── middleware/local_only.py        # Answers only this computer while nobody has to sign in
│   └── middleware/auth.py              # Caller identity (X-User-Id or OIDC token) + entitlements check
├── hgraph_oms/                         # Order core (hgraph_api's order endpoints run on it)
│   ├── model.py                        # Immutable messages, snapshots, responses
│   ├── state_machine.py                # Lifecycle transitions (pure)
│   ├── exposure.py                     # What an order is worth against a credit limit (pure)
│   ├── pre_trade.py                    # Credit and entitlement checks (pure)
│   ├── order_book.py                   # hgraph compute_node: checks + state machine
│   ├── db.py                           # Database access: SQLite path or postgresql:// URL
│   ├── settings.py                     # TENANT_ID, DATABASE_URL -> where a store keeps its data
│   ├── event_log.py                    # Append-only event log and replay
│   ├── engine_inputs.py                # Records the credit, permissions, rates and settings decisions used
│   ├── decision_replay.py              # Decides recorded messages again and compares (docs/decision-replay.md)
│   ├── proposals.py                    # Orders drafted by an agent, awaiting a person's decision
│   ├── price_requests.py               # Sales asks for a price, a trader quotes, the quote becomes an order
│   ├── products.py                     # Product list (PRODUCTS_FILE), units, lots, delivery periods (pure)
│   ├── power_hours.py                  # Peak and off-peak hours, NERC holidays (pure)
│   ├── strips.py                      # A volume and price for each month of a swap (pure)
│   ├── positions.py                    # Trades -> long or short by product and delivery month (pure)
│   ├── position_limits.py              # Futures and listed options against exchange position limits (pure)
│   ├── trades.py                       # Fills -> trade tickets -> booking pipeline input (pure)
│   ├── booking.py                      # TradeBooker: books tickets, records the outcome
│   ├── credit_messages.py              # Overrides and limit extensions, as messages for credit
│   ├── delivery.py                     # Sends booked trades and credit messages, with retry
│   ├── trade_replies.py                # The ETRM's answers: booked with a deal number, or refused
│   ├── etrm.py                        # Trade message -> deal request, in the customer's names (docs/etrm.md)
│   ├── etrm_sender.py                 # Sends deal requests over HTTP or Kafka
│   ├── firm_position.py                # The firm's position from the ETRM, less our own trades (pure, and its store)
│   ├── topic_listener.py               # Reads a Kafka topic on a background thread
│   ├── market_rates.py                 # Reference prices and FX rates set while running
│   ├── settings_log.py                 # Who changed a price, rate or role on screen
│   ├── engine_graph.py                 # hgraph wiring for the real-time engine
│   └── engine.py                       # OrderEngine: runs the graph on a thread
├── hgraph_sign_in/                     # Company sign-on for every product; installs alone, imports nothing else here
│   ├── tokens.py                       # Checks a provider's tokens
│   ├── kafka.py                        # Settings -> signing in to a Kafka broker (pure)
│   └── browser.py                      # Signs people in to a product whose own server draws its pages
├── hgraph_admin/                       # Setting up and looking after a deployment (docs/new-customer.md)
│   ├── customer_file.py                # Checks the file describing a customer (pure)
│   ├── customer_setup.py               # Compares it with the stores and applies the differences
│   ├── backup.py                       # One-file backup and restore; a new table must be added to its _STORES
│   ├── readiness.py                    # What would stop a deployment from trading (pure)
│   └── commands.py                     # hgraph-tools customer / prices / backup / replay
├── hgraph_oap_adapter/                 # hg_oap domain objects <-> pipeline dicts and stores
├── hgraph_entitlements/                # Role-based access control
├── hgraph_notification/                # Email notifications
├── hgraph_static_admin/                # Party, portfolio and credit stores + Kafka subscribers
├── compose.keycloak.yaml, keycloak/   # Local sign-in provider (docs/sign-in.md)
├── monitoring/                         # Example Prometheus settings and alerts
├── compose.demo.yaml, scripts/demo/    # Scripted demo (scripts/demo/run.sh; see its README)
├── scripts/seed_demo_data.py           # Demo data for the API
├── scripts/etrm_stand_in.py           # Stands in for the ETRM side, for tests and trying the connector
├── scripts/eval_order_parser.py        # Order parser evaluation (cases in evals/order_parser/)
│
└── tests/                              # pytest suite (mirrors source layout)
    └── conftest.py                     # Shared fixtures
```

## Code Formatting

```bash
# Check formatting
uv run black --check .

# Auto-format
uv run black .
```

Black is configured in ``pyproject.toml``:
- Line length: 120
- Target version: Python 3.12

## Type Checking

```bash
uv run mypy .
```

## CLI

The project provides a unified CLI via ``hgraph-tools``:

```bash
# Trade booking
hgraph-tools book --input_file trade.json --output_dir output/

# Entitlements management
hgraph-tools entitlements update trader1 Trader
hgraph-tools entitlements query trader1
hgraph-tools entitlements check trader1 execute_trade
hgraph-tools entitlements update ai-agent "AI Agent"
hgraph-tools entitlements list

# Setting up a customer
hgraph-tools customer setup --file customer.json
hgraph-tools customer status
hgraph-tools prices set "Henry Hub" 4.05

# Backing a deployment up (docs/backup.md)
hgraph-tools backup create --to backups/ --keep 30

# Would this version decide any recorded order differently? (docs/decision-replay.md)
hgraph-tools replay

# Static data
hgraph-tools static-admin --init-db --db-path static_data.db

# Notifications
hgraph-tools notify --file trade.json

# Parse XSD schema
hgraph-tools parse-xsd --xsd path/to/fpml.xsd --output output.json

# Check a product list
hgraph-tools products --file products.json

# OMS API for the hgraph_oms_ui front end
hgraph-tools serve --port 8000 --db-dir ./data/

# MCP server giving an AI agent read access and the ability to draft order proposals
hgraph-tools mcp --api-url http://localhost:8000 --user-id ai-agent
```

## Dependencies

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
uv pip install -e ".[oap]"            # hg_oap (installed from the sibling ../hg_oap clone)
uv pip install -e ".[test]"           # pytest, mypy, black, coverage
uv pip install -e ".[dev]"            # Everything
```
