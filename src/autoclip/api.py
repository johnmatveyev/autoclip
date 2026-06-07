"""
AutoClip Web API - FastAPI backend for dashboard
"""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from autoclip.config import get_settings, Settings
from autoclip.models import (
    JobStatus, Platform, PipelineJob, UploadResult
)
from autoclip.pipeline import get_orchestrator, get_scheduler, ChannelConfig

logger = logging.getLogger(__name__)

# Global state
orchestrator = None
scheduler = None
redis_client = None
active_websockets: set[WebSocket] = set()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    global orchestrator, scheduler, redis_client
    
    settings = get_settings()
    
    # Initialize Redis
    redis_client = redis.from_url(
        settings.queue.redis_url,
        encoding="utf-8",
        decode_responses=True,
    )
    
    # Initialize orchestrator
    orchestrator = get_orchestrator()
    await orchestrator.connect_redis()
    
    # Initialize scheduler
    scheduler = get_scheduler()
    await scheduler.load_channels()
    
    logger.info("Web API started")
    
    yield
    
    # Cleanup
    await orchestrator.close_redis()
    await redis_client.close()
    logger.info("Web API stopped")


app = FastAPI(
    title="AutoClip Dashboard",
    description="Monitoring and management UI for AutoClip pipeline",
    version="0.1.0",
    lifespan=lifespan,
)

# Templates
templates = Jinja2Templates(directory="templates")


# =============================================================================
# WebSocket Manager
# =============================================================================
class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
    
    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)
    
    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass


manager = ConnectionManager()


# =============================================================================
# Pydantic Models for API
# =============================================================================
class JobResponse(BaseModel):
    id: str
    video_id: str
    source_url: str
    title: str
    status: str
    platform: str
    priority: int
    progress: float
    current_stage: Optional[str]
    error_message: Optional[str]
    clips_count: int
    created_at: datetime
    updated_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]


class ChannelResponse(BaseModel):
    channel_id: str
    channel_name: str
    channel_url: str
    enabled: bool
    max_videos_per_run: int
    min_duration_seconds: int
    max_duration_seconds: int
    target_platforms: list[str]
    priority: int
    custom_tags: list[str]
    last_checked: Optional[datetime]
    videos_processed: int


class QueueStats(BaseModel):
    queue_length: int
    processing: int
    completed_7d: int
    failed_7d: int
    workers: list[dict]


class SystemStatus(BaseModel):
    status: str
    uptime_seconds: float
    queue: QueueStats
    channels_count: int
    channels_enabled: int
    redis_connected: bool


class ProcessRequest(BaseModel):
    url: str
    platform: str = "youtube_shorts"
    priority: int = 100


class ChannelRequest(BaseModel):
    channel_id: str
    channel_name: str = ""
    channel_url: str = ""
    enabled: bool = True
    max_videos_per_run: int = 3
    min_duration_seconds: int = 60
    max_duration_seconds: int = 600
    target_platforms: list[str] = ["youtube_shorts"]
    priority: int = 100
    custom_tags: list[str] = []


# =============================================================================
# Helper Functions
# =============================================================================
async def get_queue_stats() -> QueueStats:
    """Get queue statistics from Redis."""
    if not orchestrator or not orchestrator.redis_client:
        return QueueStats(queue_length=0, processing=0, completed_7d=0, failed_7d=0, workers=[])
    
    queue_key = f"autoclip:queue:{orchestrator.settings.queue.name}"
    queue_length = await orchestrator.redis_client.zcard(queue_key)
    
    # Processing jobs
    processing_keys = await orchestrator.redis_client.keys("autoclip:processing:*")
    workers = []
    total_processing = 0
    for key in processing_keys:
        worker_id = key.split(":")[-1]
        jobs = await orchestrator.redis_client.smembers(key)
        workers.append({
            "id": worker_id,
            "jobs_count": len(jobs),
            "jobs": list(jobs),
        })
        total_processing += len(jobs)
    
    # Completed/failed (last 7 days)
    completed = await orchestrator.redis_client.zcard("autoclip:completed")
    failed = await orchestrator.redis_client.zcard("autoclip:failed")
    
    return QueueStats(
        queue_length=queue_length,
        processing=total_processing,
        completed_7d=completed,
        failed_7d=failed,
        workers=workers,
    )


async def get_jobs_from_redis(status: Optional[str] = None, limit: int = 50) -> list[JobResponse]:
    """Get jobs from Redis."""
    if not orchestrator or not orchestrator.redis_client:
        return []
    
    jobs = []
    
    # Get from different status sets
    if status:
        keys = [f"autoclip:{status}"]
    else:
        keys = ["autoclip:pending", "autoclip:processing", "autoclip:completed", "autoclip:failed"]
    
    for key in keys:
        # Get recent entries
        entries = await orchestrator.redis_client.zrevrange(key, 0, limit - 1, withscores=True)
        for job_id, score in entries:
            job_data = await orchestrator.redis_client.hgetall(f"autoclip:job:{job_id}")
            if job_data:
                jobs.append(JobResponse(
                    id=job_data.get("id", job_id),
                    video_id=job_data.get("video_id", ""),
                    source_url=job_data.get("source_url", ""),
                    title=job_data.get("title", ""),
                    status=job_data.get("status", "unknown"),
                    platform=job_data.get("platform", ""),
                    priority=int(job_data.get("priority", 100)),
                    progress=float(job_data.get("progress", 0)),
                    current_stage=job_data.get("current_stage"),
                    error_message=job_data.get("error_message"),
                    clips_count=int(job_data.get("clips_count", 0)),
                    created_at=datetime.fromtimestamp(float(job_data.get("created_at", 0))),
                    updated_at=datetime.fromtimestamp(float(job_data.get("updated_at", 0))),
                    started_at=datetime.fromtimestamp(float(job_data["started_at"])) if job_data.get("started_at") else None,
                    completed_at=datetime.fromtimestamp(float(job_data["completed_at"])) if job_data.get("completed_at") else None,
                ))
    
    # Sort by created_at descending
    jobs.sort(key=lambda x: x.created_at, reverse=True)
    return jobs[:limit]


# =============================================================================
# WebSocket Endpoint
# =============================================================================
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Send periodic updates
            stats = await get_queue_stats()
            await websocket.send_json({
                "type": "stats_update",
                "data": stats.model_dump(),
                "timestamp": datetime.utcnow().isoformat(),
            })
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        manager.disconnect(websocket)


# =============================================================================
# HTML Dashboard Routes
# =============================================================================
@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    """Main dashboard page."""
    stats = await get_queue_stats()
    jobs = await get_jobs_from_redis(limit=20)
    channels = scheduler.channels if scheduler else []
    
    return templates.TemplateResponse("dashboard.html", {
        "request": request,
        "stats": stats,
        "jobs": jobs,
        "channels": channels,
        "platforms": [p.value for p in Platform],
        "statuses": [s.value for s in JobStatus],
    })


@app.get("/jobs", response_class=HTMLResponse)
async def jobs_page(request: Request, status: Optional[str] = None):
    """Jobs list page."""
    jobs = await get_jobs_from_redis(status=status, limit=100)
    return templates.TemplateResponse("jobs.html", {
        "request": request,
        "jobs": jobs,
        "current_status": status,
        "statuses": [s.value for s in JobStatus],
    })


@app.get("/channels", response_class=HTMLResponse)
async def channels_page(request: Request):
    """Channels management page."""
    await scheduler.load_channels() if scheduler else None
    channels = scheduler.channels if scheduler else []
    return templates.TemplateResponse("channels.html", {
        "request": request,
        "channels": channels,
        "platforms": [p.value for p in Platform],
    })


# =============================================================================
# REST API Routes
# =============================================================================
@app.get("/api/status", response_model=SystemStatus)
async def api_status():
    """Get system status."""
    stats = await get_queue_stats()
    channels = scheduler.channels if scheduler else []
    
    return SystemStatus(
        status="healthy",
        uptime_seconds=0,  # Would track actual uptime
        queue=stats,
        channels_count=len(channels),
        channels_enabled=sum(1 for c in channels if c.enabled),
        redis_connected=orchestrator.redis_client is not None if orchestrator else False,
    )


@app.get("/api/queue/stats", response_model=QueueStats)
async def api_queue_stats():
    """Get queue statistics."""
    return await get_queue_stats()


@app.get("/api/jobs", response_model=list[JobResponse])
async def api_jobs(status: Optional[str] = None, limit: int = 50):
    """Get jobs list."""
    return await get_jobs_from_redis(status=status, limit=limit)


@app.get("/api/jobs/{job_id}", response_model=JobResponse)
async def api_job_detail(job_id: str):
    """Get job details."""
    if not orchestrator or not orchestrator.redis_client:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    job_data = await orchestrator.redis_client.hgetall(f"autoclip:job:{job_id}")
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found")
    
    return JobResponse(
        id=job_data.get("id", job_id),
        video_id=job_data.get("video_id", ""),
        source_url=job_data.get("source_url", ""),
        title=job_data.get("title", ""),
        status=job_data.get("status", "unknown"),
        platform=job_data.get("platform", ""),
        priority=int(job_data.get("priority", 100)),
        progress=float(job_data.get("progress", 0)),
        current_stage=job_data.get("current_stage"),
        error_message=job_data.get("error_message"),
        clips_count=int(job_data.get("clips_count", 0)),
        created_at=datetime.fromtimestamp(float(job_data.get("created_at", 0))),
        updated_at=datetime.fromtimestamp(float(job_data.get("updated_at", 0))),
        started_at=datetime.fromtimestamp(float(job_data["started_at"])) if job_data.get("started_at") else None,
        completed_at=datetime.fromtimestamp(float(job_data["completed_at"])) if job_data.get("completed_at") else None,
    )


@app.post("/api/jobs", response_model=JobResponse)
async def api_create_job(request: ProcessRequest):
    """Create and enqueue a new job."""
    if not orchestrator:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    job = orchestrator.create_job_from_url(
        url=request.url,
        platform=request.platform,
        priority=request.priority,
    )
    
    await orchestrator.connect_redis()
    await orchestrator.enqueue_job(job)
    
    return JobResponse(
        id=job.id,
        video_id=job.video_id,
        source_url=request.url,
        title="",
        status=job.status.value,
        platform=request.platform,
        priority=request.priority,
        progress=0.0,
        current_stage=None,
        error_message=None,
        clips_count=0,
        created_at=job.created_at,
        updated_at=job.updated_at,
        started_at=None,
        completed_at=None,
    )


@app.post("/api/jobs/{job_id}/retry")
async def api_retry_job(job_id: str):
    """Retry a failed job."""
    if not orchestrator or not orchestrator.redis_client:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    # Move from failed back to pending
    await orchestrator.redis_client.zrem("autoclip:failed", job_id)
    await orchestrator.redis_client.zadd("autoclip:pending", {job_id: 0})
    
    # Update job status
    await orchestrator.redis_client.hset(f"autoclip:job:{job_id}", mapping={
        "status": JobStatus.PENDING.value,
        "error_message": "",
        "updated_at": datetime.utcnow().timestamp(),
    })
    
    return {"success": True, "message": "Job requeued for retry"}


@app.delete("/api/jobs/{job_id}")
async def api_delete_job(job_id: str):
    """Delete a job."""
    if not orchestrator or not orchestrator.redis_client:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    # Remove from all status sets
    for status in ["pending", "processing", "completed", "failed"]:
        await orchestrator.redis_client.zrem(f"autoclip:{status}", job_id)
    
    # Remove job data
    await orchestrator.redis_client.delete(f"autoclip:job:{job_id}")
    
    return {"success": True, "message": "Job deleted"}


@app.get("/api/channels", response_model=list[ChannelResponse])
async def api_channels():
    """Get all channels."""
    if not scheduler:
        return []
    
    await scheduler.load_channels()
    return [
        ChannelResponse(
            channel_id=c.channel_id,
            channel_name=c.channel_name,
            channel_url=c.channel_url,
            enabled=c.enabled,
            max_videos_per_run=c.max_videos_per_run,
            min_duration_seconds=c.min_duration_seconds,
            max_duration_seconds=c.max_duration_seconds,
            target_platforms=c.target_platforms,
            priority=c.priority,
            custom_tags=c.custom_tags,
            last_checked=c.last_checked,
            videos_processed=c.videos_processed,
        )
        for c in scheduler.channels
    ]


@app.post("/api/channels", response_model=ChannelResponse)
async def api_add_channel(request: ChannelRequest):
    """Add a new channel to monitor."""
    if not scheduler:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    channel = ChannelConfig({
        "channel_id": request.channel_id,
        "channel_name": request.channel_name,
        "channel_url": request.channel_url,
        "enabled": request.enabled,
        "max_videos_per_run": request.max_videos_per_run,
        "min_duration_seconds": request.min_duration_seconds,
        "max_duration_seconds": request.max_duration_seconds,
        "target_platforms": request.target_platforms,
        "priority": request.priority,
        "custom_tags": request.custom_tags,
    })
    
    await scheduler.add_channel(channel)
    
    return ChannelResponse(
        channel_id=channel.channel_id,
        channel_name=channel.channel_name,
        channel_url=channel.channel_url,
        enabled=channel.enabled,
        max_videos_per_run=channel.max_videos_per_run,
        min_duration_seconds=channel.min_duration_seconds,
        max_duration_seconds=channel.max_duration_seconds,
        target_platforms=channel.target_platforms,
        priority=channel.priority,
        custom_tags=channel.custom_tags,
        last_checked=None,
        videos_processed=0,
    )


@app.delete("/api/channels/{channel_id}")
async def api_remove_channel(channel_id: str):
    """Remove a channel."""
    if not scheduler:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    success = await scheduler.remove_channel(channel_id)
    if not success:
        raise HTTPException(status_code=404, detail="Channel not found")
    
    return {"success": True, "message": "Channel removed"}


@app.post("/api/channels/check")
async def api_check_channels():
    """Trigger immediate channel check."""
    if not scheduler:
        raise HTTPException(status_code=503, detail="Service unavailable")
    
    await scheduler.trigger_check_now()
    return {"success": True, "message": "Channel check triggered"}


@app.get("/api/metrics")
async def api_metrics():
    """Prometheus metrics endpoint."""
    # Return basic metrics in Prometheus format
    stats = await get_queue_stats()
    
    metrics = f"""# HELP autoclip_queue_length Number of jobs in queue
# TYPE autoclip_queue_length gauge
autoclip_queue_length {stats.queue_length}

# HELP autoclip_jobs_processing Number of jobs currently processing
# TYPE autoclip_jobs_processing gauge
autoclip_jobs_processing {stats.processing}

# HELP autoclip_jobs_completed_total Total jobs completed (7d)
# TYPE autoclip_jobs_completed_total counter
autoclip_jobs_completed_total {stats.completed_7d}

# HELP autoclip_jobs_failed_total Total jobs failed (7d)
# TYPE autoclip_jobs_failed_total counter
autoclip_jobs_failed_total {stats.failed_7d}

# HELP autoclip_workers_active Number of active workers
# TYPE autoclip_workers_active gauge
autoclip_workers_active {len(stats.workers)}
"""
    return JSONResponse(content=metrics, media_type="text/plain")


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    redis_ok = False
    if orchestrator and orchestrator.redis_client:
        try:
            await orchestrator.redis_client.ping()
            redis_ok = True
        except Exception:
            pass
    
    return {
        "status": "healthy" if redis_ok else "degraded",
        "redis": redis_ok,
        "timestamp": datetime.utcnow().isoformat(),
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)