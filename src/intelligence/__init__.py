"""
SplitStream Intelligence & Decision Engine Subsystem.
Provides FFprobe feature extraction and Random Forest inference for dynamic GOP sizing & SLA routing.
"""

from src.intelligence.extractor import extract_video_metadata, parse_fps
from src.intelligence.classifier import DecisionEngine
