"""API du tableau de bord : lecture seule, enveloppe unique {success, data, error, meta}."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg_pool import ConnectionPool
from pydantic import AwareDatetime, BaseModel

from .signals import DatabaseUnavailable, Repository, Signal, SignalRepository, to_signals
from .traffic import Track, TrafficRepository, Vessel, to_tracks

log = logging.getLogger("darkfleet_api")

MAX_HOURS = 168
MAX_TRACK = timedelta(hours=26)
POOL_TIMEOUT_S = 5
STATEMENT_TIMEOUT_MS = 10_000


class Meta(BaseModel):
    total: int
    hours: int
    last_position_at: datetime | None


class SignalsResponse(BaseModel):
    success: bool = True
    data: list[Signal]
    error: str | None = None
    meta: Meta


class VesselsMeta(BaseModel):
    total: int
    positions_last_hour: int
    last_position_at: datetime | None
    delay_s: int | None


class VesselsResponse(BaseModel):
    success: bool = True
    data: list[Vessel]
    error: str | None = None
    meta: VesselsMeta


class TracksResponse(BaseModel):
    success: bool = True
    data: list[Track]
    error: str | None = None


def create_app(repository: Repository, traffic: TrafficRepository, static_dir: Path | None = None) -> FastAPI:
    app = FastAPI(title="Dark Fleet", docs_url="/api/docs", openapi_url="/api/openapi.json")
    app.add_middleware(GZipMiddleware, minimum_size=2000)

    @app.exception_handler(DatabaseUnavailable)
    def database_unavailable(_request: Request, error: DatabaseUnavailable) -> JSONResponse:
        log.error("Base injoignable : %s", error)
        return JSONResponse(status_code=503, content={
            "success": False, "data": None, "error": "La base de données ne répond pas.", "meta": None})

    @app.get("/api/signals")
    def signals(hours: Annotated[int, Query(ge=1, le=MAX_HOURS)] = 24) -> SignalsResponse:
        rows = repository.fetch(hours)
        found = to_signals(rows)
        return SignalsResponse(data=found, meta=Meta(total=len(found), hours=hours, last_position_at=rows.latest))

    @app.get("/api/vessels")
    def vessels() -> VesselsResponse:
        latest, recent, rows = traffic.vessels()
        delay = None if latest is None else max(0, round((datetime.now(timezone.utc) - latest).total_seconds()))
        return VesselsResponse(data=[Vessel(**row) for row in rows], meta=VesselsMeta(
            total=len(rows), positions_last_hour=recent, last_position_at=latest, delay_s=delay))

    @app.get("/api/tracks")
    def tracks(mmsi: Annotated[list[int], Query(min_length=1, max_length=2)],
               start: AwareDatetime, end: AwareDatetime) -> TracksResponse:
        if not timedelta(0) < end - start <= MAX_TRACK:
            raise HTTPException(status_code=422, detail="La période doit durer entre 0 et 26 heures.")
        return TracksResponse(data=to_tracks(traffic.tracks(mmsi, start, end), mmsi))

    if static_dir and static_dir.is_dir():
        app.mount("/", StaticFiles(directory=static_dir, html=True), name="web")
    return app


def from_env() -> FastAPI:
    """Point d'entrée d'uvicorn (--factory). Compte PostgreSQL en lecture seule."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    password = os.environ.get("DB_PASSWORD", "")
    if not password:
        raise RuntimeError("DB_PASSWORD manquant : renseignez GRAFANA_DB_PASSWORD dans .env")
    pool = ConnectionPool(
        min_size=1, max_size=4, timeout=POOL_TIMEOUT_S, open=True,
        kwargs={"host": os.environ.get("DB_HOST", "timescaledb"), "dbname": os.environ.get("DB_NAME", "darkfleet"),
                "user": os.environ.get("DB_USER", "grafana"), "password": password,
                "options": f"-c default_transaction_read_only=on -c statement_timeout={STATEMENT_TIMEOUT_MS}"})
    return create_app(SignalRepository(pool), TrafficRepository(pool), Path(os.environ.get("STATIC_DIR", "/app/static")))
