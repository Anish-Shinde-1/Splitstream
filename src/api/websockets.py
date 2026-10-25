"""
SplitStream Live WebSocket Hub.
Bridges Redis Pub/Sub channels (job_events:{job_id}) to browser WebSocket clients
with sub-millisecond event streaming.
"""

import asyncio
import json
import logging
from fastapi import WebSocket, WebSocketDisconnect
import redis.asyncio as aioredis

from src.core.config import REDIS_HOST, REDIS_PORT
from src.core.redis_state import get_job_progress, get_all_chunk_timings

logger = logging.getLogger("splitstream.ws")


class ConnectionManager:
    """Manages active client WebSocket connections keyed by job_id."""

    def __init__(self):
        self.active_connections: dict[str, list[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, job_id: str):
        await websocket.accept()
        if job_id not in self.active_connections:
            self.active_connections[job_id] = []
        self.active_connections[job_id].append(websocket)
        logger.info(f"WebSocket client connected for job '{job_id}'. Total: {len(self.active_connections[job_id])}")

    def disconnect(self, websocket: WebSocket, job_id: str):
        if job_id in self.active_connections:
            if websocket in self.active_connections[job_id]:
                self.active_connections[job_id].remove(websocket)
            if not self.active_connections[job_id]:
                del self.active_connections[job_id]
        logger.info(f"WebSocket client disconnected for job '{job_id}'.")

    async def broadcast_json(self, job_id: str, data: dict):
        if job_id in self.active_connections:
            msg = json.dumps(data)
            for connection in list(self.active_connections[job_id]):
                try:
                    await connection.send_text(msg)
                except Exception:
                    self.disconnect(connection, job_id)


manager = ConnectionManager()


async def handle_job_websocket(websocket: WebSocket, job_id: str):
    """
    Subscribes to Redis Pub/Sub events for the specified job_id and pushes
    real-time chunk events directly to the client.
    """
    await manager.connect(websocket, job_id)

    # 1. Send initial state snapshot immediately to client
    try:
        current_progress = get_job_progress(job_id)
        chunk_timings = get_all_chunk_timings(job_id)
        snapshot = {
            "event": "initial_snapshot",
            "job_id": job_id,
            "progress": current_progress,
            "timings": chunk_timings,
        }
        await websocket.send_text(json.dumps(snapshot))
    except Exception as snap_err:
        logger.warning(f"Failed to send initial snapshot for {job_id}: {snap_err}")

    # 2. Connect async Redis Pub/Sub
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pubsub = r.pubsub()
    channel_name = f"job_events:{job_id}"
    await pubsub.subscribe(channel_name)

    async def listen_redis():
        try:
            async for message in pubsub.listen():
                if message["type"] == "message":
                    payload = message["data"]
                    try:
                        data = json.loads(payload)
                        await websocket.send_text(json.dumps(data))
                        if data.get("event") == "job_completed":
                            # Keep connection open for client to finish video playback
                            pass
                    except Exception as send_err:
                        logger.debug(f"Error sending payload to client: {send_err}")
                        break
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Redis PubSub listener error for {job_id}: {e}")

    redis_task = asyncio.create_task(listen_redis())

    try:
        while True:
            # Keep receiving client pings / messages to keep socket alive
            data = await websocket.receive_text()
            if data == "ping":
                await websocket.send_text(json.dumps({"event": "pong"}))
    except WebSocketDisconnect:
        manager.disconnect(websocket, job_id)
    except Exception:
        manager.disconnect(websocket, job_id)
    finally:
        redis_task.cancel()
        try:
            await pubsub.unsubscribe(channel_name)
            await pubsub.close()
            await r.close()
        except Exception:
            pass
