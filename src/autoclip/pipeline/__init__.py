"""
AutoClip Pipeline Package
Main pipeline orchestration and stage exports.
"""
from __future__ import annotations

from autoclip.pipeline.orchestrator import (
    PipelineOrchestrator,
    PipelineConfig,
    StageName,
    StageResult,
    get_orchestrator,
    run_job_worker,
)
from autoclip.pipeline.scheduler import (
    ChannelScheduler,
    ChannelConfig,
    get_scheduler,
    run_scheduler,
)

# Stage entry points
from autoclip.pipeline.stages.ingest import run_ingest
from autoclip.pipeline.stages.scene_detect import run_scene_detection
from autoclip.pipeline.stages.reframe import run_smart_reframe
from autoclip.pipeline.stages.select_clips import run_clip_selection
from autoclip.pipeline.stages.caption import run_captioning
from autoclip.pipeline.stages.render import run_rendering
from autoclip.pipeline.stages.upload import run_upload

__all__ = [
    # Orchestrator
    "PipelineOrchestrator",
    "PipelineConfig",
    "StageName",
    "StageResult",
    "get_orchestrator",
    "run_job_worker",
    
    # Scheduler
    "ChannelScheduler",
    "ChannelConfig",
    "get_scheduler",
    "run_scheduler",
    
    # Stages
    "run_ingest",
    "run_scene_detection",
    "run_smart_reframe",
    "run_clip_selection",
    "run_captioning",
    "run_rendering",
    "run_upload",
]