"""
SplitStream FastAPI Ingestion Gateway & Control Plane Service.

Integrates:
1. Asynchronous REST Endpoints (Jobs & S3 Presigning)
2. Live WebSocket Event Bus (Redis Pub/Sub relay)
3. Autonomous Platform Daemons Supervisor (Gather & Autoscaler)
4. Static Mount & Direct Delivery for Vanilla HTML5 Dashboard
"""

import os
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

from src.core.config import DEFAULT_BUCKET
from src.core.storage import ensure_bucket_exists
from src.messaging.topology import setup_queue_topology
from src.orchestration.supervisor import get_supervisor
from src.api.routes import auth, jobs, telemetry, media
from src.api.websockets import handle_job_websocket


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manages platform startup and graceful shutdown.
    Ensures S3 buckets, AMQP exchanges/queues exist, and launches
    the autonomous Gather and Autoscaling daemons.
    """
    print("\n==================================================", flush=True)
    print("   SPLITSTREAM FASTAPI GATEWAY BOOTING UP         ", flush=True)
    print("==================================================", flush=True)
    
    # 1. Initialize S3 & AMQP Messaging Infrastructure
    try:
        ensure_bucket_exists(DEFAULT_BUCKET, retries=1, delay=0.1)
        setup_queue_topology()
        print(" [OK] Storage bucket and AMQP messaging topology verified.", flush=True)
    except Exception as infra_err:
        print(f" [!] Notice: Infrastructure initialization check: {infra_err}", flush=True)


    # 2. Launch Autonomous Platform Daemons
    supervisor = get_supervisor()
    supervisor.start()

    yield

    # 3. Clean Shutdown
    print(" [GATEWAY] Shutting down SplitStream platform daemons...", flush=True)
    supervisor.stop()


app = FastAPI(
    title="SplitStream Gateway",
    description="Intelligent, Cost-Aware Distributed Media Pipeline API",
    version="1.0.0",
    lifespan=lifespan,
)

# Enable CORS for local client and browser testing
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register API Routers
app.include_router(auth.router)
app.include_router(jobs.router)
app.include_router(telemetry.router)
app.include_router(media.router)


@app.websocket("/ws/jobs/{job_id}")
async def websocket_job_events(websocket: WebSocket, job_id: str):
    """Real-time bi-directional WebSocket connection for streaming chunk events."""
    await handle_job_websocket(websocket, job_id)


# Mount Static Frontend
FRONTEND_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "frontend"))
if os.path.exists(FRONTEND_DIR):
    app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")

    @app.get("/")
    async def serve_index():
        return FileResponse(os.path.join(FRONTEND_DIR, "index.html"))
