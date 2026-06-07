"""
AutoClip Pipeline Orchestrator
Coordinates all pipeline stages with retries, queue management, and monitoring.
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Optional
from dataclasses import dataclass, field

import redis.asyncio as redis

from autoclip.config import get_settings
from autoclip.models import JobStatus, PipelineJob, VideoMetadata, VideoSource

logger = logging.getLogger(__name__)


class StageName(str, Enum):
    """Pipeline stage names."""
    INGEST = "ingest"
    SCENE_DETECTION = "scene_detection"
    SMART_REFRAME = "smart_reframe"
    CLIP_SELECTION = "clip_selection"
    CAPTIONING = "captioning"
    RENDERING = "rendering"
    UPLOADING = "uploading"


@dataclass
class StageResult:
    """Result of a pipeline stage execution."""
    stage: StageName
    success: bool
    job: PipelineJob
    error: Optional[str] = None
    duration_seconds: float = 0.0
    retry_count: int = 0


@dataclass
class PipelineConfig:
    """Configuration for pipeline execution."""
    max_retries: int = 3
    retry_delay_seconds: int = 60
    stage_timeout_seconds: int = 1800  # 30 minutes per stage
    enable_checkpointing: bool = True
    checkpoint_dir: Path = Path("./checkpoints")


class PipelineOrchestrator:
    """Orchestrates the full video processing pipeline."""
    
    # Stage execution order
    STAGES = [
        (StageName.INGEST, "run_ingest"),
        (StageName.SCENE_DETECTION, "run_scene_detection"),
        (StageName.SMART_REFRAME, "run_smart_reframe"),
        (StageName.CLIP_SELECTION, "run_clip_selection"),
        (StageName.CAPTIONING, "run_captioning"),
        (StageName.RENDERING, "run_rendering"),
        (StageName.UPLOADING, "run_upload"),
    ]
    
    def __init__(self, config: Optional[PipelineConfig] = None):
        self.config = config or PipelineConfig()
        self.settings = get_settings()
        self.redis_client: Optional[redis.Redis] = None
        self._stage_functions: dict[StageName, Callable] = {}
        self._register_stages()
    
    def _register_stages(self) -> None:
        """Register all stage functions."""
        # Import here to avoid circular imports
        from autoclip.pipeline.stages.ingest import run_ingest
        from autoclip.pipeline.stages.scene_detect import run_scene_detection
        from autoclip.pipeline.stages.reframe import run_smart_reframe
        from autoclip.pipeline.stages.select_clips import run_clip_selection
        from autoclip.pipeline.stages.caption import run_captioning
        from autoclip.pipeline.stages.render import run_rendering
        from autoclip.pipeline.stages.upload import run_upload
        
        self._stage_functions = {
            StageName.INGEST: run_ingest,
            StageName.SCENE_DETECTION: run_scene_detection,
            StageName.SMART_REFRAME: run_smart_reframe,
            StageName.CLIP_SELECTION: run_clip_selection,
            StageName.CAPTIONING: run_captioning,
            StageName.RENDERING: run_rendering,
            StageName.UPLOADING: run_upload,
        }
    
    async def connect_redis(self) -> None:
        """Connect to Redis for queue management."""
        if self.redis_client is None:
            self.redis_client = redis.from_url(
                self.settings.queue.redis_url,
                max_connections=self.settings.queue.pool_size,
                decode_responses=True,
            )
            await self.redis_client.ping()
    
    async def close_redis(self) -> None:
        """Close Redis connection."""
        if self.redis_client:
            await self.redis_client.close()
            self.redis_client = None
    
    # =========================================================================
    # Job Queue Management
    # =========================================================================
    
    async def enqueue_job(self, job: PipelineJob) -> str:
        """Add a job to the processing queue."""
        await self.connect_redis()
        
        job_id = job.id
        queue_key = f"autoclip:queue:{self.settings.queue.name}"
        
        # Store job data
        job_data = self._serialize_job(job)
        await self.redis_client.hset(f"autoclip:job:{job_id}", mapping=job_data)
        
        # Add to queue with priority (lower score = higher priority)
        priority = job.config_snapshot.get("priority", 100)
        await self.redis_client.zadd(queue_key, {job_id: priority})
        
        # Set TTL for job data (7 days)
        await self.redis_client.expire(f"autoclip:job:{job_id}", 604800)
        
        logger.info(f"Enqueued job {job_id} with priority {priority}")
        return job_id
    
    async def dequeue_job(self, worker_id: str) -> Optional[PipelineJob]:
        """Get next job from queue for processing."""
        await self.connect_redis()
        
        queue_key = f"autoclip:queue:{self.settings.queue.name}"
        processing_key = f"autoclip:processing:{worker_id}"
        
        # Atomic move from queue to processing set
        # Using Lua script for atomicity
        lua_script = """
        local job_id = redis.call('ZPOPMIN', KEYS[1], 1)
        if job_id then
            redis.call('SADD', KEYS[2], job_id[1])
            redis.call('HSET', 'autoclip:job:' .. job_id[1], 'worker_id', ARGV[1], 'started_at', ARGV[2])
            return job_id[1]
        end
        return nil
        """
        
        script = self.redis_client.register_script(lua_script)
        job_id = await script(
            keys=[queue_key, processing_key],
            args=[worker_id, datetime.utcnow().isoformat()]
        )
        
        if job_id:
            job_data = await self.redis_client.hgetall(f"autoclip:job:{job_id}")
            if job_data:
                return self._deserialize_job(job_data)
        
        return None
    
    async def requeue_job(self, job: PipelineJob, delay_seconds: int = 0) -> None:
        """Requeue a job for retry."""
        await self.connect_redis()
        
        job_id = job.id
        queue_key = f"autoclip:queue:{self.settings.queue.name}"
        
        # Update retry count
        job.retry_count += 1
        job_data = self._serialize_job(job)
        await self.redis_client.hset(f"autoclip:job:{job_id}", mapping=job_data)
        
        if delay_seconds > 0:
            # Schedule for later using a delayed queue
            delayed_key = "autoclip:queue:delayed"
            execute_at = (datetime.utcnow() + timedelta(seconds=delay_seconds)).timestamp()
            await self.redis_client.zadd(delayed_key, {job_id: execute_at})
            
            # Also schedule a mover to move it back to main queue
            # (In production, use a separate scheduler process)
        else:
            priority = job.config_snapshot.get("priority", 100)
            await self.redis_client.zadd(queue_key, {job_id: priority})
    
    async def complete_job(self, job: PipelineJob, worker_id: str) -> None:
        """Mark job as completed and clean up."""
        await self.connect_redis()
        
        job_id = job.id
        processing_key = f"autoclip:processing:{worker_id}"
        
        # Remove from processing set
        await self.redis_client.srem(processing_key, job_id)
        
        # Update job status
        job_data = self._serialize_job(job)
        await self.redis_client.hset(f"autoclip:job:{job_id}", mapping=job_data)
        
        # Move to completed set
        completed_key = "autoclip:completed"
        await self.redis_client.zadd(completed_key, {job_id: datetime.utcnow().timestamp()})
        await self.redis_client.expire(completed_key, 86400 * 7)  # Keep 7 days
        
        logger.info(f"Completed job {job_id} with status {job.status}")
    
    async def fail_job(self, job: PipelineJob, worker_id: str, error: str) -> None:
        """Mark job as failed and handle retry logic."""
        await self.connect_redis()
        
        job_id = job.id
        processing_key = f"autoclip:processing:{worker_id}"
        
        # Remove from processing
        await self.redis_client.srem(processing_key, job_id)
        
        job.status = JobStatus.FAILED
        job.error_message = error
        job.completed_at = datetime.utcnow()
        
        # Check retry
        if job.retry_count < self.config.max_retries:
            delay = self.config.retry_delay_seconds * (2 ** job.retry_count)  # Exponential backoff
            logger.warning(f"Job {job_id} failed, retrying in {delay}s (attempt {job.retry_count + 1})")
            await self.requeue_job(job, delay)
        else:
            logger.error(f"Job {job_id} failed permanently after {job.retry_count} retries")
            job_data = self._serialize_job(job)
            await self.redis_client.hset(f"autoclip:job:{job_id}", mapping=job_data)
            
            # Move to failed set
            failed_key = "autoclip:failed"
            await self.redis_client.zadd(failed_key, {job_id: datetime.utcnow().timestamp()})
    
    def _serialize_job(self, job: PipelineJob) -> dict:
        """Serialize job to Redis hash."""
        import json
        
        def serialize_value(v: Any) -> Any:
            if isinstance(v, (str, int, float, bool)) or v is None:
                return v
            if isinstance(v, datetime):
                return v.isoformat()
            if isinstance(v, Path):
                return str(v)
            if isinstance(v, Enum):
                return v.value
            if isinstance(v, list):
                return json.dumps([serialize_value(i) for i in v])
            if isinstance(v, dict):
                return json.dumps({k: serialize_value(val) for k, val in v.items()})
            if hasattr(v, '__dict__'):
                return json.dumps({k: serialize_value(val) for k, val in v.__dict__.items()})
            return str(v)
        
        data = {}
        for key, value in job.__dict__.items():
            data[key] = serialize_value(value)
        
        return data
    
    def _deserialize_job(self, data: dict) -> PipelineJob:
        """Deserialize job from Redis hash."""
        import json
        
        def deserialize_value(v: str, target_type: Any = None) -> Any:
            if v is None:
                return None
            try:
                return json.loads(v)
            except (json.JSONDecodeError, TypeError):
                return v
        
        job = PipelineJob()
        for key, value in data.items():
            if hasattr(job, key):
                setattr(job, key, deserialize_value(value))
        
        return job
    
    # =========================================================================
    # Pipeline Execution
    # =========================================================================
    
    async def run_pipeline(self, job: PipelineJob) -> PipelineJob:
        """Execute the full pipeline for a job."""
        logger.info(f"Starting pipeline for job {job.id}")
        job.started_at = datetime.utcnow()
        
        for stage_name, stage_func_name in self.STAGES:
            stage_func = self._stage_functions.get(stage_name)
            if not stage_func:
                logger.error(f"No function registered for stage {stage_name}")
                job.status = JobStatus.FAILED
                job.error_message = f"Missing stage function: {stage_name}"
                break
            
            logger.info(f"Running stage {stage_name} for job {job.id}")
            job.current_stage = stage_name.value
            
            try:
                # Run with timeout
                job = await asyncio.wait_for(
                    stage_func(job),
                    timeout=self.config.stage_timeout_seconds
                )
                
                # Check if stage marked job as failed
                if job.status == JobStatus.FAILED:
                    logger.error(f"Stage {stage_name} failed for job {job.id}: {job.error_message}")
                    break
                
                # Save checkpoint if enabled
                if self.config.enable_checkpointing:
                    await self._save_checkpoint(job, stage_name)
                
            except asyncio.TimeoutError:
                job.status = JobStatus.FAILED
                job.error_message = f"Stage {stage_name} timed out after {self.config.stage_timeout_seconds}s"
                logger.error(f"Stage {stage_name} timeout for job {job.id}")
                break
            except Exception as e:
                job.status = JobStatus.FAILED
                job.error_message = f"Stage {stage_name} error: {str(e)}"
                logger.exception(f"Stage {stage_name} exception for job {job.id}")
                break
        
        job.completed_at = datetime.utcnow()
        
        if job.status != JobStatus.FAILED:
            job.status = JobStatus.COMPLETED
            logger.info(f"Pipeline completed successfully for job {job.id}")
        
        return job
    
    async def _save_checkpoint(self, job: PipelineJob, stage: StageName) -> None:
        """Save job checkpoint after each stage."""
        checkpoint_dir = self.config.checkpoint_dir
        checkpoint_dir.mkdir(parents=True, exist_ok=True)
        
        checkpoint_file = checkpoint_dir / f"{job.id}_{stage.value}.json"
        import json
        
        # Save minimal state for recovery
        checkpoint_data = {
            "job_id": job.id,
            "stage": stage.value,
            "video_id": job.video_id,
            "status": job.status.value,
            "scenes_count": len(job.scenes),
            "clips_count": len(job.clips),
            "timestamp": datetime.utcnow().isoformat(),
        }
        
        with open(checkpoint_file, "w") as f:
            json.dump(checkpoint_data, f)
    
    # =========================================================================
    # Job Creation Helpers
    # =========================================================================
    
    @staticmethod
    def create_job_from_url(
        url: str,
        platform: str = "youtube_shorts",
        priority: int = 100,
        config_overrides: Optional[dict] = None
    ) -> PipelineJob:
        """Create a new pipeline job from a YouTube URL."""
        job = PipelineJob()
        job.config_snapshot = {
            "source_url": url,
            "target_platform": platform,
            "priority": priority,
            **(config_overrides or {}),
        }
        return job
    
    @staticmethod
    def create_job_from_local(
        file_path: Path,
        title: str = "",
        platform: str = "youtube_shorts",
        priority: int = 100,
        config_overrides: Optional[dict] = None
    ) -> PipelineJob:
        """Create a new pipeline job from a local video file."""
        job = PipelineJob()
        job.video_metadata = VideoMetadata(
            source=VideoSource.LOCAL,
            source_url=str(file_path),
            title=title or file_path.stem,
            file_path=file_path,
            file_size_bytes=file_path.stat().st_size if file_path.exists() else 0,
        )
        job.video_id = job.video_metadata.id
        job.config_snapshot = {
            "source_path": str(file_path),
            "target_platform": platform,
            "priority": priority,
            **(config_overrides or {}),
        }
        return job


# Global orchestrator instance
_orchestrator: Optional[PipelineOrchestrator] = None


def get_orchestrator() -> PipelineOrchestrator:
    """Get or create the global orchestrator."""
    global _orchestrator
    if _orchestrator is None:
        _orchestrator = PipelineOrchestrator()
    return _orchestrator


async def run_job_worker(worker_id: str, max_jobs: int = 0) -> None:
    """Run a worker that processes jobs from the queue."""
    orchestrator = get_orchestrator()
    jobs_processed = 0
    
    logger.info(f"Worker {worker_id} started")
    
    try:
        while max_jobs == 0 or jobs_processed < max_jobs:
            job = await orchestrator.dequeue_job(worker_id)
            
            if job is None:
                # No jobs available, wait and retry
                await asyncio.sleep(5)
                continue
            
            logger.info(f"Worker {worker_id} processing job {job.id}")
            
            try:
                job = await orchestrator.run_pipeline(job)
                
                if job.status == JobStatus.COMPLETED:
                    await orchestrator.complete_job(job, worker_id)
                else:
                    await orchestrator.fail_job(job, worker_id, job.error_message or "Unknown error")
                    
            except Exception as e:
                logger.exception(f"Worker {worker_id} error processing job {job.id}")
                await orchestrator.fail_job(job, worker_id, str(e))
            
            jobs_processed += 1
            
    finally:
        await orchestrator.close_redis()
        logger.info(f"Worker {worker_id} stopped after {jobs_processed} jobs")