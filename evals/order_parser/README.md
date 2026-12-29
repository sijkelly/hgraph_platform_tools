# Order parser evaluation

Measures how accurately free text is turned into order fields, by the fixed rules
(`hgraph_api/services/order_rules.py`) and by an AI model (`hgraph_api/services/nlp_order_parser.py`).
`POST /api/v1/orders/parse-nlp` tries the rules first and asks a model only about what they cannot settle.

- `cases.jsonl` — one case per line: the message, today's date, the known counterparties, optional UI
  context, and the expected value of every field (`null` where the message does not give one).
- Grading is exact, per field, after normalisation: numbers compare as numbers, text ignores case and
  surrounding space, delivery periods compare by the dates they cover. A field expected to be `null` is
  only correct if the parser leaves it out, so inventing a value counts as an error. Grading uses no model.

**The cases here are synthetic.** They were written to cover the situations the parser prompt describes
(shorthand, client-side messages, missing years, unknown products, embedded instructions), not taken from
real order flow. Replace or extend them with real, anonymised messages before relying on the numbers.

```bash
# Show what would run, without calling a model
uv run python scripts/eval_order_parser.py --dry-run

# Score the fixed rules, free and offline. Exits 1 if they were sure of any wrong reading
uv run python scripts/eval_order_parser.py --rules

# Run it: one call per case to the model the AI_ settings name (see .env.example)
# --price: that model's US dollars per million input and output tokens; 0 0 for one you host
# --ask-key: prompts for the key without showing or saving it; otherwise it is AI_API_KEY
uv run python scripts/eval_order_parser.py --yes --price 4 20 --ask-key --output evals/order_parser/results.json

# Grade the saved replies again, after correcting a case's expected values, without calling a model
uv run python scripts/eval_order_parser.py --regrade --output evals/order_parser/results.json
```

To compare models, run it once per model with a different `--output`.

- Every reply is saved to `--output` as it arrives. Running the same command again sends only the cases that
  are not there yet. Use a new file after changing the prompt or the model.
- The run stops at the first request that fails, and once the file records `--max-cost` dollars (default 1).
  The limit is checked after each reply, so one reply can take the total past it.

The results file holds the messages themselves. Git ignores `evals/order_parser/results*.json` and
`evals/order_parser/private*`. Keep real messages in files with those names, or outside the repository, because
this repository is public.
