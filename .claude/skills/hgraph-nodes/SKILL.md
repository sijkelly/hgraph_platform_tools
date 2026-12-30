---
name: hgraph-nodes
description: Write or review hgraph nodes, graphs and engine wiring in this repository. Use when changing hgraph_oms/order_book.py, engine_graph.py or engine.py, when adding a compute_node, sink_node, graph or push_queue, or when a node ticks when it should not.
---

# hgraph nodes in this repository

Adapted from the guides for AI assistants in [hgraph](https://github.com/hhenson/hgraph), which cover C++ as well
(MIT licence, see `LICENSE-hgraph` beside this file). Check anything version-specific against the hgraph release in
`uv.lock`.

## Is a node needed?

- Business rules go in pure functions on plain Python values (`pre_trade.py`, `state_machine.py`, `exposure.py`).
  A node reads its inputs, calls one, and returns the result.
- Only `engine.py`, `engine_graph.py` and `order_book.py` import hgraph. `tests/test_project_rules.py` checks this.
- Prefer joining existing nodes in a `@graph` to writing a new node. Write a node for a new step on each tick, a
  side effect, or state that must last between ticks.

## Graphs

- The body of a `@graph` runs once, when the graph is built. Its arguments are connections, not values: never read a
  time-series value there, or choose what to build from one.
- Choose settings such as `enforce_entitlements` when the graph is built and pass them to nodes as plain arguments.

## Compute and sink nodes

- Use `@compute_node` for a node with an output and `@sink_node` for one with only a side effect.
- `active` names the inputs that trigger the node, `valid` those that need a value before it runs. By default every
  input does both, so an input that may never tick stops the node from ever running. Leave it out of `valid` and test
  `.valid` before reading it, as `order_book` does with `credit`.
- Reading an input's `.value` gives its latest value, even if it did not tick now. Use `.modified` to ask whether it
  did.
- Return `None` for no output. Do not send an unchanged value on to keep the code simple.
- For a `TSD`, return only the keys that changed; use `REMOVE_IF_EXISTS` to take one away.
- Take the time from the engine (`last_modified_time`), never the clock, so that a simulation gives the same result.

## Speed and state

- Everything in a node's body runs on every tick. Parse, look up and build once, outside it.
- Work must not grow with everything ever received. Keep an index or a running figure in `STATE`, update it from what
  changed, and test it against the simple full calculation over many messages, including removals.
- State is private to the node and lost on restart. If it affects later decisions, it must be rebuilt from the event
  log, as `order_book` is from `initial_orders`.

## Threads and the outside world

- Other threads reach the graph only through the sender that `push_queue` provides. They never touch nodes, inputs or
  state.
- The sender returns `False` once the graph has stopped. Never ignore that: the message was lost.
- A message sent is not a message processed. Confirm to the outside world only from the graph's output, after the
  event log has it.
- Inputs that must stay in order share one queue. Separate queues give no order between them.
- A callback on the graph thread holds up every order while it runs. Hand slow work, such as Kafka, to another thread.
- Whatever starts a thread stops it and waits for it, including when starting failed part-way.

## Tests

- Test the pure function first, then the node through `eval_node` from `hgraph.test`, over several ticks: the first,
  a change, no change, and a removal.
- Test each input arriving late or never.
- Compare whole results rather than counting nodes or ticks inside the graph.

## Before handing over

Look through the change for work that could move out of the node body, state that is not rebuilt after a restart,
an input that could stop the node from running, and loops over everything held.
