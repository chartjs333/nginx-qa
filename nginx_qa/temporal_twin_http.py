"""Authenticated Temporal Digital Twin API; observation ingress is one-way."""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import os
from pathlib import Path
import re
import sqlite3

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .temporal_twin import (MAX_REQUEST, Store, TwinError, decode, exact, instant,
                            key, name, now, require, sha)

MAX_POLICY = 1024 * 1024
ROLES = {"admin", "reader", "source", "operator", "module", "player"}


def private_input(path, max_bytes):
    require(isinstance(path, Path) and path.is_absolute(), "CONFIGURATION_REQUIRED", 503)
    try:
        with path.open("rb") as stream:
            data = stream.read(max_bytes + 1)
    except OSError:
        raise TwinError("CONFIGURATION_UNAVAILABLE", 503) from None
    require(len(data) <= max_bytes, "CONFIGURATION_LIMIT", 503)
    return data


class Policy:
    def __init__(self, document):
        exact(document, ("actors",))
        actors = document["actors"]
        require(isinstance(actors, dict) and 1 <= len(actors) <= 512, "INVALID_POLICY", 503)
        seen = set()
        self.actors = actors
        for actor, info in actors.items():
            name(actor)
            exact(info, ("sha256", "role", "twins", "enabled"), ("expires_at", "scope", "branches", "game_scenarios"))
            secret = sha(info["sha256"])
            require(secret not in seen and info["role"] in ROLES and type(info["enabled"]) is bool,
                    "INVALID_POLICY", 503)
            seen.add(secret)
            twins = info["twins"]
            require(isinstance(twins, list) and 1 <= len(twins) <= 128, "INVALID_POLICY", 503)
            for twin in twins:
                name(twin)
            require(len(set(twins)) == len(twins), "INVALID_POLICY", 503)
            if "expires_at" in info:
                instant(info["expires_at"])
            role = info["role"]
            require("game_scenarios" not in info or (role == "module" and type(info["game_scenarios"]) is bool), "INVALID_POLICY", 503)
            if role == "source":
                require(len(twins) == 1 and "scope" in info and "branches" not in info, "INVALID_POLICY", 503)
                scope = info["scope"]
                require(isinstance(scope, dict) and 1 <= len(scope) <= 128, "INVALID_POLICY", 503)
                for node, metrics in scope.items():
                    name(node)
                    require(isinstance(metrics, list) and 1 <= len(metrics) <= 128, "INVALID_POLICY", 503)
                    for metric in metrics:
                        key(metric)
                    require(len(set(metrics)) == len(metrics), "INVALID_POLICY", 503)
            elif role == "module":
                require(len(twins) == 1 and isinstance(info.get("scope"), list) and len(info["scope"]) == 1
                        and isinstance(info.get("branches"), list) and len(info["branches"]) <= 64
                        and (info["branches"] or info.get("game_scenarios") is True),
                        "INVALID_POLICY", 503)
                name(info["scope"][0])
                for branch in info["branches"]:
                    name(branch)
            else:
                require(role != "player" or len(twins) == 1, "INVALID_POLICY", 503)
                require("scope" not in info and "branches" not in info, "INVALID_POLICY", 503)

    def authenticate(self, authorization, twin, permitted):
        require(isinstance(authorization, str) and authorization.startswith("Bearer ")
                and 32 <= len(authorization[7:]) <= 512, "UNAUTHORIZED", 401)
        token = authorization[7:]
        require(re.fullmatch(r"[!-~]+", token), "UNAUTHORIZED", 401)
        hashed = hashlib.sha256(token.encode()).hexdigest()
        match = None
        for actor, info in self.actors.items():
            if hmac.compare_digest(info["sha256"], hashed):
                match = (actor, info)
        require(match is not None, "UNAUTHORIZED", 401)
        actor, info = match
        require(info["enabled"] and ("expires_at" not in info or instant(info["expires_at"]) > now()),
                "UNAUTHORIZED", 401)
        require(info["role"] in permitted and twin in info["twins"], "FORBIDDEN", 403)
        return actor, info


def policy_loader(path):
    def load():
        try:
            return Policy(decode(private_input(path, MAX_POLICY), MAX_POLICY))
        except (TwinError, TypeError, ValueError, KeyError):
            # No credential hashes or policy content in error messages.
            raise TwinError("POLICY_UNAVAILABLE", 503) from None
    return load


async def request_body(request):
    length = request.headers.get("content-length")
    if length is not None:
        require(length.isdecimal() and int(length) <= MAX_REQUEST, "PAYLOAD_LIMIT", 413)
    raw = bytearray()
    async for part in request.stream():
        raw.extend(part)
        require(len(raw) <= MAX_REQUEST, "PAYLOAD_LIMIT", 413)
    return decode(bytes(raw))


def create_app(store, load_policy, game=None):
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def no_cache(request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(TwinError)
    async def known_error(_, exc):
        return JSONResponse({"error": exc.code}, status_code=exc.status)

    @app.exception_handler(sqlite3.Error)
    async def db_error(_, __):
        return JSONResponse({"error": "AUTHORITY_UNAVAILABLE"}, status_code=503)

    # All operations are bounded and executed outside the async event loop.
    async def authorize(req, twin, roles):
        name(twin)
        policy = await asyncio.to_thread(load_policy)
        return policy.authenticate(req.headers.get("authorization"), twin, roles)

    @app.get("/healthz")
    async def health():
        await asyncio.to_thread(store.ready)
        await asyncio.to_thread(load_policy)
        if game is not None:
            await asyncio.to_thread(game.ready)
        return {"ready": True}

    @app.post("/v1/twins/{twin}")
    async def create(twin: str, request: Request):
        actor, _ = await authorize(request, twin, {"admin"})
        return await asyncio.to_thread(store.create, twin, actor, await request_body(request))

    @app.post("/v1/twins/{twin}/branches/{branch}/evolve")
    async def evolve(twin: str, branch: str, request: Request):
        actor, _ = await authorize(request, twin, {"admin"})
        return await asyncio.to_thread(store.evolve, twin, actor, branch, await request_body(request))

    @app.post("/v1/twins/{twin}/observations")
    async def observe(twin: str, request: Request):
        actor, info = await authorize(request, twin, {"source"})
        body = await request_body(request)
        exact(body, ("event_id", "observed_at", "node", "measurements"), ("expected_head",))
        node = name(body["node"])
        require(isinstance(body["measurements"], dict))
        require(node in info["scope"] and set(body["measurements"]) <= set(info["scope"][node]),
                "OBSERVATION_OUTSIDE_SCOPE", 403)
        return await asyncio.to_thread(store.observe, twin, actor, body)

    @app.post("/v1/twins/{twin}/fork")
    async def fork(twin: str, request: Request):
        actor, _ = await authorize(request, twin, {"admin"})
        return await asyncio.to_thread(store.fork, twin, actor, await request_body(request))

    @app.post("/v1/twins/{twin}/forecast")
    async def forecast(twin: str, request: Request):
        actor, _ = await authorize(request, twin, {"admin"})
        return await asyncio.to_thread(store.forecast, twin, actor, await request_body(request))

    @app.get("/v1/twins/{twin}/branches/{branch}/head")
    async def head(twin: str, branch: str, request: Request):
        await authorize(request, twin, {"admin", "reader"})
        return await asyncio.to_thread(store.head, twin, branch)

    @app.get("/v1/twins/{twin}/branches/{branch}/history")
    async def history(twin: str, branch: str, request: Request, limit: str = "50", before: str | None = None):
        await authorize(request, twin, {"admin", "reader"})
        require(limit.isdecimal() and len(limit) <= 3)
        return await asyncio.to_thread(store.history, twin, branch, int(limit), before)

    @app.get("/v1/twins/{twin}/snapshots/{ident}")
    async def snapshot(twin: str, ident: str, request: Request):
        await authorize(request, twin, {"admin", "reader"})
        return await asyncio.to_thread(store.snapshot, twin, ident)

    @app.get("/v1/twins/{twin}/branches/{branch}/plan")
    async def plan(twin: str, branch: str, request: Request, snapshot: str | None = None):
        await authorize(request, twin, {"operator", "admin"})
        name(branch)
        return await asyncio.to_thread(store.plan, twin, branch, snapshot)

    @app.get("/v1/twins/{twin}/snapshots/{ident}/nodes/{node}")
    async def projection(twin: str, ident: str, node: str, request: Request):
        _, info = await authorize(request, twin, {"module", "admin", "reader"})
        name(node)
        if info["role"] == "module":
            require(node in info["scope"], "FORBIDDEN", 403)
            snap = await asyncio.to_thread(store.snapshot, twin, ident)
            approved = snap["branch"] in info["branches"]
            if not approved and game is not None and info.get("game_scenarios") is True:
                approved = await asyncio.to_thread(game.permits_projection, twin, ident)
            require(approved, "FORBIDDEN", 403)
        result = await asyncio.to_thread(store.projection, twin, ident, node)
        if game is not None and result["state"]["kind"] == "organ-model":
            result["physiology"] = await asyncio.to_thread(game.physiology_for_snapshot, twin, ident, node)
        return result

    if game is not None:
        from .temporal_twin_game_http import register
        register(app, store, game, authorize, request_body)
    return app


def configured_store():
    ident = os.environ.get("TWIN_AUTHORITY_ID")
    file = os.environ.get("TWIN_DB_DSN_FILE")
    path = os.environ.get("TWIN_SQLITE_PATH")
    require(bool(file) != bool(path), "EXPLICIT_AUTHORITY_REQUIRED", 503)
    secret = private_input(Path(file), 8192).decode("utf-8").strip() if file else None
    require(not file or bool(secret), "CONFIGURATION_REQUIRED", 503)
    return Store(identity=ident, sqlite_path=path, dsn=secret)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("init", "init-game", "serve"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=8085, type=int)
    args = parser.parse_args()
    try:
        store = configured_store()
        if args.command == "init":
            store.initialize()
        elif args.command == "init-game":
            from .temporal_twin_game import Game
            Game(store).initialize()
        else:
            import uvicorn
            policy = policy_loader(Path(os.environ.get("TWIN_POLICY_FILE", "")))
            store.ready()
            policy()
            game = None
            if os.environ.get("TWIN_GAME_ENABLED") == "1":
                from .temporal_twin_game import Game
                game = Game(store)
                game.ready()
            uvicorn.run(create_app(store, policy, game), host=args.host, port=args.port,
                        access_log=False, log_level="warning")
    except (TwinError, OSError, ValueError, sqlite3.Error):
        parser.exit(1, "temporal twin authority or configuration unavailable\n")


if __name__ == "__main__":
    main()
