#!/usr/bin/env python3
"""
CLI entrypoint to run the SplitStream Intelligent Scatter (Map) Pipeline.
Usage:
  python run_splitter.py [optional_path_to_video.mp4]
"""

import sys
from src.scatter.splitter import main

if __name__ == "__main__":
    main()
