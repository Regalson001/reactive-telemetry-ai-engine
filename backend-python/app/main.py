import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from .broker import broker
from .config import settings
from .detector import detector
from .models import (
    Incident,
    SimulationRequest,
    TelemetryBatch,
    TelemetryEvent,
)
from .triage import triage_service

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

logger = logging.getLogger("telemetry-engine")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting %s", settings.app_name)
    yield
    logger.info("Stopping %s", settings.app_name)


app = FastAPI(
    title=settings.app_name,
    description=(
        "Real-time telemetry ingestion, anomaly detection, "
        "incident triage, and streaming API."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def event_to_dict(event: TelemetryEvent) -> dict[str, Any]:
    return event.model_dump(mode="json")


def incident_to_dict(incident: Incident) -> dict[str, Any]:
    return incident.model_dump(mode="json")


@app.get("/")
async def root():
    return {
        "name": settings.app_name,
        "status": "online",
        "docs": "/docs",
        "health": "/health",
    }


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "telemetry-backend",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/v1/metrics")
async def get_metrics():
    return {
        "metrics": [
            "cpu_usage",
            "memory_usage",
            "latency_ms",
            "temperature_c",
            "packet_loss",
        ]
    }


@app.get("/api/v1/stats")
async def get_stats():
    events = broker.recent(1000)

    metric_values: dict[str, list[float]] = {}

    for event in events:
        metric_values.setdefault(event["metric"], []).append(
            float(event["value"])
        )

    metrics = {}

    for name, values in metric_values.items():
        metrics[name] = {
            "count": len(values),
            "average": round(sum(values) / len(values), 3),
            "latest": values[-1],
            "minimum": min(values),
            "maximum": max(values),
        }

    return {
        "events_received": len(events),
        "incidents": len(detector.recent_incidents(500)),
        "metrics": metrics,
        "detector": detector.statistics(),
    }


@app.get("/api/v1/events")
async def get_events(
    limit: int = Query(default=100, ge=1, le=1000),
):
    return {
        "events": broker.recent(limit),
        "count": min(limit, len(broker.history)),
    }


@app.post("/api/v1/telemetry/batch")
async def ingest_batch(batch: TelemetryBatch):
    accepted = 0
    new_incidents: list[dict[str, Any]] = []

    for event in batch.events:
        payload = event_to_dict(event)

        await broker.publish(payload)
        accepted += 1

        incident = detector.process(event)

        if incident:
            new_incidents.append(incident_to_dict(incident))

    return {
        "status": "accepted",
        "accepted": accepted,
        "incidents_detected": len(new_incidents),
        "incidents": new_incidents,
    }


@app.post("/api/v1/simulate/burst")
async def simulate_burst(request: SimulationRequest):
    events = []

    for index in range(request.count):
        event = TelemetryEvent(
            device_id=request.device_id,
            metric=request.metric,
            value=50 + request.amplitude * (index + 1),
            unit="%",
            tags={"source": "api-simulator", "scenario": "burst"},
        )
        events.append(event)

    result = await ingest_batch(TelemetryBatch(events=events))

    return {
        "scenario": "burst",
        **result,
    }


@app.post("/api/v1/simulate/drift")
async def simulate_drift(request: SimulationRequest):
    events = []

    for index in range(request.count):
        event = TelemetryEvent(
            device_id=request.device_id,
            metric=request.metric,
            value=30 + (index * request.amplitude / max(request.count, 1)),
            unit="%",
            tags={"source": "api-simulator", "scenario": "drift"},
        )
        events.append(event)

    result = await ingest_batch(TelemetryBatch(events=events))

    return {
        "scenario": "drift",
        **result,
    }


@app.get("/api/v1/incidents")
async def get_incidents(
    limit: int = Query(default=100, ge=1, le=500),
):
    incidents = detector.recent_incidents(limit)

    return {
        "incidents": [
            incident_to_dict(incident)
            for incident in incidents
        ],
        "count": len(incidents),
    }


@app.get("/api/v1/incidents/{incident_id}")
async def get_incident(incident_id: str):
    incident = detector.get_incident(incident_id)

    if incident is None:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        )

    return incident_to_dict(incident)


@app.post("/api/v1/incidents/{incident_id}/triage")
async def generate_triage(incident_id: str):
    incident = detector.get_incident(incident_id)

    if incident is None:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        )

    result = await triage_service.generate(incident)

    incident.triage = result.model_dump(mode="json")

    return result.model_dump(mode="json")


@app.websocket("/ws/stream")
async def websocket_stream(websocket: WebSocket):
    await websocket.accept()
    queue = await broker.subscribe()

    try:
        # Send recent events to initialise the dashboard.
        for event in broker.recent(30):
            await websocket.send_json(event)

        while True:
            event = await queue.get()
            await websocket.send_json(event)
            queue.task_done()

    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected")

    except Exception as exc:
        logger.warning("WebSocket stream ended: %s", exc)

    finally:
        await broker.unsubscribe(queue)


@app.get("/api/v1/stream/events")
async def server_sent_events():
    async def event_generator():
        queue = await broker.subscribe()

        try:
            while True:
                try:
                    event = await asyncio.wait_for(
                        queue.get(),
                        timeout=15,
                    )
                    yield f"data: {json.dumps(event)}\n\n"
                    queue.task_done()

                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"

        finally:
            await broker.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
