"""
Stands in for the customer's Endur side, to try the connector without an Endur system.

It keeps the rules in ``docs/endur.md`` and nothing more: it is not Endur, does not check names against any
reference data, and forgets every deal when it stops.

    python scripts/endur_stand_in.py --port 8095
"""

import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

__all__ = ("EndurStandIn", "serve")

_FIRST_DEAL = 100001


class EndurStandIn:
    """The deals booked so far, by reference."""

    def __init__(self) -> None:
        self.deals: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()

    def handle(self, request: Any) -> tuple[int, dict[str, Any]]:
        """Return the HTTP status and reply for one deal request."""
        if not isinstance(request, dict) or request.get("requestVersion") != "1" or not request.get("reference"):
            return 422, {"error": "Not a deal request this understands"}
        with self._lock:
            return self._apply(request)

    def _apply(self, request: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        reference, version, action = request["reference"], request["version"], request["action"]
        deal = self.deals.get(reference)
        if deal is not None and version <= deal["version"]:
            return 200, {"dealNumber": deal["dealNumber"]}  # a repeat: answer as before, change nothing
        if action == "new":
            if deal is not None:
                return 409, {"error": f"{reference} is already deal {deal['dealNumber']}"}
            deal = self.deals[reference] = {"dealNumber": str(_FIRST_DEAL + len(self.deals))}
        elif action not in ("amend", "cancel"):
            return 422, {"error": f"Unknown action '{action}'"}
        elif deal is None:
            return 422, {"error": f"There is no deal for {reference} to {action}"}
        elif deal["status"] == "Cancelled":
            return 422, {"error": f"Deal {deal['dealNumber']} is already cancelled"}
        deal.update(version=version, request=request)
        deal["status"] = "Cancelled" if action == "cancel" else request["dealStatus"]
        return 200, {"dealNumber": deal["dealNumber"]}


def serve(port: int, token: str = "") -> tuple[ThreadingHTTPServer, EndurStandIn]:
    """Return a server on this machine, not yet running, and the deals behind it. Port 0 picks a free one."""
    stand_in = EndurStandIn()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if token and self.headers.get("Authorization") != f"Bearer {token}":
                self._answer(401, {"error": "Wrong or missing token"})
                return
            try:
                request = json.loads(body)
            except ValueError:
                request = None
            self._answer(*stand_in.handle(request))

        def do_GET(self) -> None:
            self._answer(200, {"deals": list(stand_in.deals.values())})

        def _answer(self, status: int, reply: dict[str, Any]) -> None:
            data = json.dumps(reply, indent=2).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args: Any) -> None:
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler), stand_in


def main() -> None:
    parser = argparse.ArgumentParser(description="Stand in for the Endur side of the connector")
    parser.add_argument("--port", type=int, default=8095)
    parser.add_argument("--token", default="", help="Refuse requests without this bearer token")
    args = parser.parse_args()
    server, _stand_in = serve(args.port, args.token)
    print(f"Taking deal requests at http://127.0.0.1:{server.server_port}/ (GET shows the deals)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
