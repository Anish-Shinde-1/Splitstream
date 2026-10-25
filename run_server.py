"""
SplitStream Production Server Entrypoint.
Boots the FastAPI Ingestion Gateway, WebSocket Hub, Static Frontend,
and launches the autonomous Gather Daemon & Predictive Autoscaler supervisor.
"""

import os
import sys
import argparse
import uvicorn

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="SplitStream Ingestion Gateway & Dashboard Server")
    parser.add_argument("--host", default="0.0.0.0", help="Binding host address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8000, help="Server port (default: 8000)")
    parser.add_argument("--reload", action="store_true", help="Enable uvicorn hot reloading for development")
    args = parser.parse_args()

    print("==================================================", flush=True)
    print("   SPLITSTREAM DISTRIBUTED PIPELINE GATEWAY       ", flush=True)
    print(f"   API & Web Dashboard: http://localhost:{args.port} ", flush=True)
    print("   WebSocket Event Bus: /ws/jobs/{job_id}         ", flush=True)
    print("==================================================", flush=True)

    uvicorn.run(
        "src.api.main:app",
        host=args.host,
        port=args.port,
        reload=args.reload,
        log_level="info",
    )


if __name__ == "__main__":
    main()
