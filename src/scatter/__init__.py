"""
SplitStream Scatter Subsystem (Map Phase).
Orchestrates intelligent video feature extraction, ML classification, GOP slicing, S3 decoupling, and RabbitMQ dispatch.
"""

from src.scatter.slicer import slice_video
from src.scatter.dispatcher import upload_chunks_to_s3, dispatch_transcode_tasks
from src.scatter.splitter import run_scatter_pipeline
