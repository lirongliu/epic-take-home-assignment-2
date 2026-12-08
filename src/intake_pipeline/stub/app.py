"""Single-process HTTP stub with real latency, capacity limits, and billing."""

import asyncio
import base64
import binascii
import hashlib
import json
import os
import random
from dataclasses import asdict, dataclass

from aiohttp import web

from intake_pipeline.stub.config import Config


@dataclass
class Counters:
    billed_calls: int = 0
    admitted_calls: int = 0
    current_in_flight: int = 0
    max_in_flight: int = 0
    server_error_calls: int = 0
    over_capacity_calls: int = 0
    successful_calls: int = 0
    disconnected_calls: int = 0


class State:
    """Owned by one event loop. Counter updates never await, so need no lock."""

    def __init__(self, config: Config):
        self.reset(config)

    def reset(self, config: Config) -> None:
        self.config = config
        self.counters = Counters()
        self.random = random.Random(config.latency_seed)

    def admit(self) -> tuple[int, bool] | None:
        """Bill every valid call; only admitted calls advance the schedules."""
        counts, config = self.counters, self.config
        counts.billed_calls += 1
        if counts.current_in_flight >= config.in_flight_capacity:
            counts.over_capacity_calls += 1
            return None
        counts.admitted_calls += 1
        counts.current_in_flight += 1
        counts.max_in_flight = max(counts.max_in_flight, counts.current_in_flight)
        latency = (
            config.latency_ms
            if config.latency_mode == "fixed"
            else self.random.randint(config.latency_jitter_min_ms, config.latency_jitter_max_ms)
        )
        failure = bool(
            config.failure_every_n and counts.admitted_calls % config.failure_every_n == 0
        )
        return latency, failure


def error(code: str, message: str, status: int = 400) -> web.Response:
    return web.json_response({"error": {"code": code, "message": message}}, status=status)


async def read_json(request: web.Request, *, allow_empty: bool = False):
    """Validate the wire format before billing or changing configuration."""
    raw = await request.read()
    if allow_empty and not raw:
        return {}
    if request.content_type != "application/json":
        raise ValueError("Content-Type must be application/json")
    return json.loads(raw)


def create_app(config: Config | None = None) -> web.Application:
    """Create isolated stub state; the server must enable handler cancellation."""
    app = web.Application(client_max_size=0)
    state = State(config if config is not None else Config.from_env())
    routes = web.RouteTableDef()

    @routes.get("/healthz")
    async def health(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    @routes.get("/v1/stats")
    async def stats(request: web.Request) -> web.Response:
        return web.json_response(asdict(state.counters))

    @routes.post("/v1/reset")
    async def reset(request: web.Request) -> web.Response:
        try:
            config = state.config.patch(await read_json(request, allow_empty=True))
        except ValueError as exc:
            return error("invalid_request", str(exc))
        if state.counters.current_in_flight:
            return error("requests_in_flight", "Reset requires an idle stub", 409)
        state.reset(config)
        return web.json_response({"config": asdict(config), "stats": asdict(state.counters)})

    @routes.post("/v1/annotate")
    async def annotate(request: web.Request) -> web.Response:
        try:
            body = await read_json(request)
            if not isinstance(body, dict) or set(body) != {"content_b64"}:
                raise ValueError("Expected exactly one field: content_b64")
            if not isinstance(body["content_b64"], str):
                raise TypeError("content_b64 must be a standard base64 string")
            content = base64.b64decode(body["content_b64"], validate=True)
        except (ValueError, TypeError, binascii.Error) as exc:
            return error("invalid_request", str(exc))

        admission = state.admit()
        if admission is None:
            return error("over_capacity", "Annotation capacity is full", 429)
        latency_ms, failure = admission
        counts = state.counters
        try:
            # aiohttp cancels this await when the client disconnects.
            await asyncio.sleep(latency_ms / 1000)
            if failure:
                body = {"error": {"code": "server_error", "message": "Scheduled server failure"}}
            else:
                body = {
                    "annotation": {
                        "sha256": hashlib.sha256(content).hexdigest(),
                        "bytes": len(content),
                    }
                }
            body["meta"] = {"latency_ms": latency_ms}
            response = web.json_response(
                body, status=state.config.failure_status if failure else 200
            )
            # Finish sending inside the slot's lifetime, not after returning the handler.
            await response.prepare(request)
            await response.write_eof()
            if failure:
                counts.server_error_calls += 1
            else:
                counts.successful_calls += 1
            return response
        except (OSError, asyncio.CancelledError):
            counts.disconnected_calls += 1
            raise
        finally:
            counts.current_in_flight -= 1

    app.add_routes(routes)
    return app


def run(port: int) -> None:
    """Run one process; cancel disconnected handlers so their slots are released."""
    web.run_app(
        create_app(), host=os.getenv("STUB_HOST", "127.0.0.1"), port=port, handler_cancellation=True
    )
