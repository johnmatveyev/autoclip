"""
AutoClip - Automated Viral Clip Extraction & Publishing Pipeline

Transform landscape videos into vertical shorts for YouTube Shorts, TikTok, and Facebook Reels.
"""
from __future__ import annotations

from autoclip.config import get_settings, Settings, AppConfig
from autoclip.models import (
    JobStatus,
    Platform,
    VideoSource,
    VideoMetadata,
    Scene,
    Clip,
    PipelineJob,
    UploadResult,
    CaptionSegment,
)
from autoclip.pipeline import (
    PipelineOrchestrator,
    PipelineConfig,
    ChannelScheduler,
    ChannelConfig,
    get_orchestrator,
    get_scheduler,
    run_job_worker,
    run_scheduler,
)

# API (optional)
try:
    from autoclip.api import app as api_app
except ImportError:
    api_app = None

__version__ = "0.1.0"

__all__ = [
    # Config
    "get_settings",
    "Settings",
    "AppConfig",
    
    # Models
    "JobStatus",
    "Platform",
    "VideoSource",
    "VideoMetadata",
    "Scene",
    "Clip",
    "PipelineJob",
    "UploadResult",
    "CaptionSegment",
    
    # Pipeline
    "PipelineOrchestrator",
    "PipelineConfig",
    "ChannelScheduler",
    "ChannelConfig",
    "get_orchestrator",
    "get_scheduler",
    "run_job_worker",
    "run_scheduler",
    
    # API
    "api_app",
]