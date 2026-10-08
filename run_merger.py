#!/usr/bin/env python3
"""
CLI entrypoint to run the manual SplitStream Merger (Gatherer / Reducer).
Usage:
  python run_merger.py [optional_job_id]
"""

from src.gather.cli import main

if __name__ == "__main__":
    main()
