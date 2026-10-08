#!/usr/bin/env python3
"""
CLI entrypoint to run the SplitStream Event-Driven Gather Daemon.
Usage:
  python run_gather.py            # Starts background listener
  python run_gather.py <job_id>   # Runs immediate reduce for a specific job
"""

import sys
from src.gather.daemon import start_daemon, reduce_job

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] != "--daemon":
        reduce_job(sys.argv[1])
    else:
        start_daemon()
