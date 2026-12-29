"""Counts the API's responses by kind, for monitoring."""

import threading

from starlette.types import ASGIApp, Message, Receive, Scope, Send

__all__ = ("ResponseCounter",)


class ResponseCounter:
    """Counts HTTP responses in ``app.state.response_counts``, by class of status code (``2xx``, ``5xx``)."""

    def __init__(self, app: ASGIApp):
        self.app = app
        self._lock = threading.Lock()

    def _count(self, scope: Scope, status: int) -> None:
        state = scope["app"].state
        with self._lock:
            counts = getattr(state, "response_counts", None)
            if counts is None:
                counts = state.response_counts = {f"{kind}xx": 0 for kind in range(2, 6)}
            kind = f"{status // 100}xx"
            counts[kind] = counts.get(kind, 0) + 1

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        answered = False

        async def counted(message: Message) -> None:
            nonlocal answered
            if message["type"] == "http.response.start":
                answered = True
                self._count(scope, message["status"])
            await send(message)

        try:
            await self.app(scope, receive, counted)
        except Exception:
            if not answered:
                self._count(scope, 500)  # what the server answers for it
            raise
