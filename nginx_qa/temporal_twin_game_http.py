"""Authenticated, same-origin game routes; player cannot act as a reviewer."""
import asyncio
from pathlib import Path
from fastapi import Request
from fastapi.responses import FileResponse, HTMLResponse, Response
from .temporal_twin import TwinError
from .temporal_twin_organs import simulate
from .temporal_twin_physiology import SOURCES, PROFILES
from .temporal_twin_coupled import EVIDENCE
from .temporal_twin_game_ui import HTML, CSS, JS

HEADERS = {"Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
           "Referrer-Policy": "no-referrer", "X-Content-Type-Options": "nosniff"}


def register(app, store, game, authorize, body):
    @app.get("/game")
    async def page():
        return HTMLResponse(HTML, headers=HEADERS)

    @app.get("/game/style.css")
    async def style():
        return Response(CSS, media_type="text/css", headers=HEADERS)

    @app.get("/game/body.webp")
    async def body_image():
        return FileResponse(Path(__file__).with_name("temporal_twin_body.webp"),
                            media_type="image/webp", headers=HEADERS)

    @app.get("/game/development.webp")
    async def development_image():
        return FileResponse(Path(__file__).with_name("temporal_twin_development.webp"),
                            media_type="image/webp", headers=HEADERS)

    @app.get("/game/app.js")
    async def script():
        return Response(JS, media_type="application/javascript", headers=HEADERS)

    @app.get("/v1/twins/{twin}/game/history")
    async def history(twin: str, request: Request):
        await authorize(request, twin, {"player", "admin"})
        return await asyncio.to_thread(store.history, twin, "actual", 100)

    @app.get("/v1/twins/{twin}/game/snapshots/{ident}")
    async def snapshot(twin: str, ident: str, request: Request):
        await authorize(request, twin, {"player", "admin"})
        snap = await asyncio.to_thread(store.snapshot, twin, ident)
        try:
            computed = simulate(snap["graph"])
        except TwinError:
            computed = None  # older generic snapshots stay readable
        return {**snap, "simulation": computed, "physiology": await asyncio.to_thread(game.physiology_for_snapshot, twin, ident)}

    @app.get("/v1/twins/{twin}/game/physiology/catalog")
    async def physiology_catalog(twin: str, request: Request):
        await authorize(request, twin, {"player", "admin"})
        return {"sources": {k: {"file": v[0], "pages": v[1], "mechanism_pages": v[2]} for k,v in SOURCES.items()},
                "profiles": list(PROFILES), "validated": False,
                "coupled_evidence": {k:{"pages":p,"mechanism":m} for k,(p,m) in EVIDENCE.items()}}

    @app.get("/v1/twins/{twin}/game/development/{ident}")
    async def development(twin: str, ident: str, request: Request):
        await authorize(request, twin, {"player", "admin"})
        return await asyncio.to_thread(game.development_info, twin, ident)

    @app.post("/v1/twins/{twin}/game/development")
    async def advance_development(twin: str, request: Request):
        actor, _ = await authorize(request, twin, {"player"})
        row = await asyncio.to_thread(game.propose_development, twin, actor, await body(request))
        return {k: row[k] for k in ("id", "artifact", "status", "result", "error")}

    @app.post("/v1/twins/{twin}/game/scenarios")
    async def propose(twin: str, request: Request):
        actor, _ = await authorize(request, twin, {"player"})
        return await asyncio.to_thread(game.propose, twin, actor, await body(request))

    @app.get("/v1/twins/{twin}/game/scenarios")
    async def scenarios(twin: str, request: Request):
        await authorize(request, twin, {"player", "admin"})
        # The native binding and reviewer identities stay in the operator plane.
        return await asyncio.to_thread(game.public_list, twin)

    @app.post("/v1/twins/{twin}/game/scenarios/{ident}/select")
    async def select(twin: str, ident: str, request: Request):
        await authorize(request, twin, {"player"})
        return await asyncio.to_thread(game.select, twin, ident)

    @app.get("/v1/twins/{twin}/game/plan")
    async def plan(twin: str, request: Request):
        await authorize(request, twin, {"operator", "admin"})
        return await asyncio.to_thread(game.plan, twin)

    @app.get("/v1/twins/{twin}/game/artifacts/{ident}")
    async def artifact(twin: str, ident: str, request: Request):
        await authorize(request, twin, {"admin"})
        return await asyncio.to_thread(game.artifact, twin, ident)
