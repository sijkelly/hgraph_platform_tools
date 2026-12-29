"""Run the order parser evaluation.

Usage:
    uv run python scripts/eval_order_parser.py --dry-run
    uv run python scripts/eval_order_parser.py --rules
    uv run python scripts/eval_order_parser.py --yes --output results.json --price 4 20 [--ask-key] [--max-cost 1]
    uv run python scripts/eval_order_parser.py --regrade --output results.json

Each case is one call to the model the AI_ settings name (see .env.example), which may cost money, so
nothing is sent without --yes.  Every reply is saved to --output as it arrives, and a case
already saved there is graded from the file instead of being sent again.  See evals/order_parser/README.md.
"""

import argparse
import getpass
import json
import os
import sys
from typing import Any

from hgraph_api.services.language_model import ModelUnavailableError, configured_model
from hgraph_api.services.nlp_order_parser import ORDER_FIELDS, parse_order_text
from hgraph_api.services.order_rules import read_with_rules
from hgraph_api.services.parser_eval import (
    CaseResult,
    EvalCase,
    case_inputs,
    grade_case,
    grade_saved,
    load_cases,
    run_cases,
    summarise,
)

DEFAULT_CASES = os.path.join(os.path.dirname(__file__), "..", "evals", "order_parser", "cases.jsonl")


def _write(path: str, content: dict[str, Any]) -> None:
    """Replace the file in one step, so an interrupted run never leaves half a file."""
    with open(f"{path}.tmp", "w", encoding="utf-8") as fh:
        json.dump(content, fh, indent=2)
    os.replace(f"{path}.tmp", path)


def _print_summary(summary: dict[str, Any]) -> None:
    print(f"\nCases fully correct: {summary['cases_passed']}/{summary['cases']}")
    print(f"Field accuracy:      {summary['field_accuracy']:.1%}")
    for name in ORDER_FIELDS:
        print(f"  {name:<16} {summary['per_field'][name]:.0%}")
    for failure in summary["failures"]:
        print(f"\n{failure['id']}" + (f": {failure['error']}" if failure["error"] else ""))
        for name, values in failure["wrong"].items():
            if not failure["error"]:
                print(f"  {name}: expected {values['expected']!r}, got {values['got']!r}")


def _score_rules(cases: list[EvalCase]) -> int:
    """Score the fixed rules, which need no model. Exit 1 if they were sure of a wrong reading."""
    results, sure = [], 0
    wrong_but_sure = []
    for case in cases:
        reading = read_with_rules(case.text, case.context, counterparties=case.counterparties, today=case.today)
        result = grade_case(case, reading.fields)
        results.append(result)
        sure += not reading.doubts
        if not reading.doubts and not result.passed:
            wrong_but_sure.append(case.id)
    _print_summary(summarise(results))
    print(f"\nSettled without a model: {sure}/{len(cases)}, of which wrong: {len(wrong_but_sure)}")
    for case_id in wrong_but_sure:
        print(f"  {case_id}")
    return 1 if wrong_but_sure else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Evaluate the order parser against labelled messages.")
    parser.add_argument("--cases", default=DEFAULT_CASES, help="JSON-lines file of cases")
    parser.add_argument("--limit", type=int, default=None, help="Only run the first N cases")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="List the cases; send nothing")
    mode.add_argument("--rules", action="store_true", help="Score the fixed rules alone; send nothing")
    mode.add_argument("--regrade", action="store_true", help="Grade the replies saved in --output; send nothing")
    mode.add_argument("--yes", action="store_true", help="Confirm that the API calls may be made")
    parser.add_argument("--output", default=None, help="JSON file to save every reply and the scores to")
    parser.add_argument(
        "--price",
        type=float,
        nargs=2,
        metavar=("IN", "OUT"),
        help="The model's price in US dollars per million input and output tokens; 0 0 for one you host",
    )
    parser.add_argument("--ask-key", action="store_true", help="Prompt for the API key; it is not shown or saved")
    parser.add_argument(
        "--max-cost", type=float, default=1.0, help="Stop once --output records this many US dollars (default: 1)"
    )
    parser.add_argument("--min-accuracy", type=float, default=None, help="Exit 1 if field accuracy is below this (0-1)")
    args = parser.parse_args(argv)

    cases = load_cases(args.cases)[: args.limit]
    print(f"{len(cases)} case(s) from {os.path.relpath(args.cases)}")

    if args.dry_run:
        for case in cases:
            print(f"  {case.id}: {case.text[:90]!r}")
        return 0
    if args.rules:
        return _score_rules(cases)
    if not (args.yes or args.regrade):
        print("Nothing sent. This may cost money; re-run with --yes to go ahead, or --dry-run to list the cases.")
        return 2
    if not args.output:
        print("Nothing sent. Give --output, so that every reply is kept and need not be paid for twice.")
        return 2
    if args.yes and args.price is None:
        print("Nothing sent. Give the model's --price, so that --max-cost can be applied.")
        return 2

    saved: dict[str, dict[str, Any]] = {}
    model_name = ""
    if os.path.exists(args.output):
        with open(args.output, encoding="utf-8") as fh:
            earlier = json.load(fh)
        saved, model_name = earlier["replies"], earlier["model"]

    results = {
        case.id: grade_saved(case, saved[case.id])
        for case in cases
        if case.id in saved and saved[case.id]["inputs"] == case_inputs(case)
    }
    to_send = [] if args.regrade else [case for case in cases if case.id not in results]
    if results:
        print(f"{len(results)} already saved in {args.output}; {len(to_send)} to send")

    usage: dict[str, int] = {}

    def spent() -> float:
        return sum(reply["cost_usd"] for reply in saved.values())

    def save() -> None:
        _write(args.output, {"model": model_name, "cost_usd": spent(), "replies": saved})

    def record(result: CaseResult) -> bool:
        results[result.case.id] = result
        saved[result.case.id] = {
            "inputs": case_inputs(result.case),
            "parsed": result.parsed,
            "error": result.error,
            "usage": dict(usage),
            "cost_usd": sum(usage[name] * price for name, price in zip(("input_tokens", "output_tokens"), args.price))
            / 1e6,
        }
        usage.clear()
        save()
        print(f"  {'ok   ' if result.passed else 'wrong'} {result.case.id}  (${spent():.3f} so far)")
        return spent() < args.max_cost

    failure = ""
    if to_send:
        if spent() >= args.max_cost:
            print(f"Nothing sent. {args.output} already records ${spent():.3f}; the limit is ${args.max_cost:.2f}.")
            return 2
        if args.ask_key:
            key = getpass.getpass("API key (nothing appears as you paste; press Return after): ").strip()
            if not key:
                print("Nothing sent. No key was given.")
                return 2
            os.environ["AI_API_KEY"] = key
        try:
            model = configured_model()
        except ModelUnavailableError as exc:
            print(f"Nothing sent. {exc}")
            return 2
        if saved and model_name != model.name:
            print(f"Nothing sent. {args.output} holds replies from {model_name}; use another file for {model.name}.")
            return 2
        model_name = model.name
        print(f"Asking {model_name}")
        save()  # fails here, before anything is paid for, if the file cannot be written
        try:
            run_cases(to_send, lambda *a, **kw: parse_order_text(*a, usage=usage, model=model, **kw), record)
        except ModelUnavailableError as exc:
            failure = f"{exc} ({exc.__cause__})"

    summary = summarise(results[case.id] for case in cases if case.id in results)
    if summary["cases"]:
        _print_summary(summary)
    tokens = {name: sum(r["usage"].get(name, 0) for r in saved.values()) for name in ("input_tokens", "output_tokens")}
    print(f"\nTokens used: {tokens['input_tokens']} in, {tokens['output_tokens']} out; cost ${spent():.3f}")
    print(f"Every reply is saved in {args.output}")

    missing = len(cases) - summary["cases"]
    if failure:
        print(f"\nSTOPPED: {failure}")
    elif missing and to_send:
        print(f"\nSTOPPED at the ${args.max_cost:.2f} limit")
    if missing:
        print(f"{missing} of {len(cases)} case(s) have no result, so the scores above are not for the full set.")
        return 3
    if args.min_accuracy is not None and summary["field_accuracy"] < args.min_accuracy:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
