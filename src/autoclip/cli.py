"""
AutoClip CLI
Command-line interface for the AutoClip video processing pipeline.
"""
from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path
from typing import Optional

import click
import yaml

from autoclip.config import get_settings, Settings
from autoclip.models import PipelineJob, Platform, VideoSource, VideoMetadata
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


# Configure logging
def setup_logging(level: str = "INFO", json_format: bool = False) -> None:
    """Configure application logging."""
    log_level = getattr(logging, level.upper(), logging.INFO)
    
    if json_format:
        import json
        from datetime import datetime
        
        class JSONFormatter(logging.Formatter):
            def format(self, record):
                log_data = {
                    "timestamp": datetime.utcnow().isoformat(),
                    "level": record.levelname,
                    "logger": record.name,
                    "message": record.getMessage(),
                    "module": record.module,
                    "function": record.funcName,
                    "line": record.lineno,
                }
                if record.exc_info:
                    log_data["exception"] = self.formatException(record.exc_info)
                return json.dumps(log_data)
        
        handler = logging.StreamHandler()
        handler.setFormatter(JSONFormatter())
    else:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S"
            )
        )
    
    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.handlers = [handler]
    
    # Reduce noise from third-party libraries
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("yt_dlp").setLevel(logging.WARNING)


@click.group()
@click.option("--log-level", default="INFO", type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"]))
@click.option("--json-logs", is_flag=True, help="Output logs in JSON format")
@click.option("--config", "config_path", type=click.Path(exists=True), help="Path to config YAML")
@click.pass_context
def cli(ctx: click.Context, log_level: str, json_logs: bool, config_path: Optional[str]) -> None:
    """AutoClip - Automated viral clip extraction and publishing pipeline."""
    setup_logging(log_level, json_logs)
    
    # Store config path in context for subcommands
    ctx.ensure_object(dict)
    ctx.obj["config_path"] = config_path
    
    # Initialize settings
    if config_path:
        # Settings will load from the provided config file
        pass


@cli.command()
@click.argument("url")
@click.option("--platform", type=click.Choice(["youtube_shorts", "tiktok", "facebook_reels"]), 
              default="youtube_shorts", help="Target platform")
@click.option("--priority", default=100, type=int, help="Job priority (lower = higher priority)")
@click.option("--wait", is_flag=True, help="Wait for job completion and show result")
@click.pass_context
def process(ctx: click.Context, url: str, platform: str, priority: int, wait: bool) -> None:
    """Process a single YouTube video URL through the pipeline."""
    async def _process():
        orchestrator = get_orchestrator()
        
        # Create job
        job = PipelineOrchestrator.create_job_from_url(
            url=url,
            platform=platform,
            priority=priority,
        )
        
        click.echo(f"Created job: {job.id}")
        click.echo(f"URL: {url}")
        click.echo(f"Platform: {platform}")
        
        # Enqueue
        await orchestrator.connect_redis()
        await orchestrator.enqueue_job(job)
        click.echo("Job enqueued successfully")
        
        if wait:
            click.echo("Waiting for completion...")
            # In a real implementation, you'd poll for job status
            # For now, just run synchronously
            job = await orchestrator.run_pipeline(job)
            
            click.echo(f"Job completed with status: {job.status}")
            if job.clips:
                for clip in job.clips:
                    click.echo(f"  Clip: {clip.id} ({clip.platform.value}) - "
                             f"Score: {clip.viral_score:.2f} - "
                             f"Output: {clip.output_path}")
            if job.error_message:
                click.echo(f"Error: {job.error_message}")
        
        await orchestrator.close_redis()
    
    asyncio.run(_process())


@cli.command()
@click.argument("file_path", type=click.Path(exists=True))
@click.option("--title", default="", help="Video title")
@click.option("--platform", type=click.Choice(["youtube_shorts", "tiktok", "facebook_reels"]), 
              default="youtube_shorts", help="Target platform")
@click.option("--priority", default=100, type=int, help="Job priority")
@click.option("--wait", is_flag=True, help="Wait for completion")
@click.pass_context
def process_local(ctx: click.Context, file_path: str, title: str, platform: str, 
                  priority: int, wait: bool) -> None:
    """Process a local video file through the pipeline."""
    async def _process():
        orchestrator = get_orchestrator()
        
        path = Path(file_path)
        job = PipelineOrchestrator.create_job_from_local(
            file_path=path,
            title=title or path.stem,
            platform=platform,
            priority=priority,
        )
        
        click.echo(f"Created job: {job.id}")
        click.echo(f"File: {path}")
        click.echo(f"Platform: {platform}")
        
        await orchestrator.connect_redis()
        await orchestrator.enqueue_job(job)
        click.echo("Job enqueued successfully")
        
        if wait:
            click.echo("Waiting for completion...")
            job = await orchestrator.run_pipeline(job)
            
            click.echo(f"Job completed with status: {job.status}")
            if job.clips:
                for clip in job.clips:
                    click.echo(f"  Clip: {clip.id} ({clip.platform.value}) - "
                             f"Score: {clip.viral_score:.2f} - "
                             f"Output: {clip.output_path}")
            if job.error_message:
                click.echo(f"Error: {job.error_message}")
        
        await orchestrator.close_redis()
    
    asyncio.run(_process())


@cli.command()
@click.option("--worker-id", default="worker-1", help="Unique worker identifier")
@click.option("--max-jobs", default=0, type=int, help="Max jobs to process (0 = infinite)")
@click.pass_context
def worker(ctx: click.Context, worker_id: str, max_jobs: int) -> None:
    """Run a pipeline worker that processes jobs from the queue."""
    click.echo(f"Starting worker: {worker_id}")
    click.echo(f"Max jobs: {max_jobs if max_jobs > 0 else 'unlimited'}")
    
    try:
        asyncio.run(run_job_worker(worker_id, max_jobs))
    except KeyboardInterrupt:
        click.echo("\nWorker stopped by user")
    except Exception as e:
        click.echo(f"Worker error: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.option("--channel-id", required=True, help="YouTube channel ID")
@click.option("--channel-name", default="", help="Channel name/handle")
@click.option("--channel-url", default="", help="Full channel URL")
@click.option("--max-videos", default=3, type=int, help="Max videos per check")
@click.option("--min-duration", default=60, type=int, help="Minimum video duration (seconds)")
@click.option("--max-duration", default=600, type=int, help="Maximum video duration (seconds)")
@click.option("--platforms", default="youtube_shorts", help="Comma-separated target platforms")
@click.option("--priority", default=100, type=int, help="Job priority")
@click.pass_context
def add_channel(ctx: click.Context, channel_id: str, channel_name: str, channel_url: str,
                max_videos: int, min_duration: int, max_duration: int,
                platforms: str, priority: int) -> None:
    """Add a YouTube channel to the monitoring scheduler."""
    async def _add():
        scheduler = get_scheduler()
        await scheduler.load_channels()
        
        channel = ChannelConfig({
            "channel_id": channel_id,
            "channel_name": channel_name,
            "channel_url": channel_url,
            "enabled": True,
            "max_videos_per_run": max_videos,
            "min_duration_seconds": min_duration,
            "max_duration_seconds": max_duration,
            "target_platforms": [p.strip() for p in platforms.split(",")],
            "priority": priority,
            "custom_tags": [],
        })
        
        await scheduler.add_channel(channel)
        click.echo(f"Added channel: {channel_name or channel_id}")
    
    asyncio.run(_add())


@cli.command()
@click.option("--channel-id", required=True, help="YouTube channel ID to remove")
@click.pass_context
def remove_channel(ctx: click.Context, channel_id: str) -> None:
    """Remove a channel from the monitoring scheduler."""
    async def _remove():
        scheduler = get_scheduler()
        await scheduler.load_channels()
        
        success = await scheduler.remove_channel(channel_id)
        if success:
            click.echo(f"Removed channel: {channel_id}")
        else:
            click.echo(f"Channel not found: {channel_id}", err=True)
    
    asyncio.run(_remove())


@cli.command()
@click.pass_context
def list_channels(ctx: click.Context) -> None:
    """List all monitored channels."""
    async def _list():
        scheduler = get_scheduler()
        await scheduler.load_channels()
        
        if not scheduler.channels:
            click.echo("No channels configured")
            return
        
        click.echo(f"{'ID':<30} {'Name':<30} {'Enabled':<8} {'Max/Run':<8} {'Platforms'}")
        click.echo("-" * 100)
        
        for ch in scheduler.channels:
            click.echo(f"{ch.channel_id:<30} {ch.channel_name:<30} "
                      f"{str(ch.enabled):<8} {ch.max_videos_per_run:<8} "
                      f"{','.join(ch.target_platforms)}")
    
    asyncio.run(_list())


@cli.command()
@click.pass_context
def check_now(ctx: click.Context) -> None:
    """Manually trigger a check of all monitored channels."""
    async def _check():
        scheduler = get_scheduler()
        await scheduler.load_channels()
        
        click.echo("Checking all channels...")
        await scheduler.trigger_check_now()
        click.echo("Channel check completed")
    
    asyncio.run(_check())


@cli.command()
@click.pass_context
def run_scheduler_cmd(ctx: click.Context) -> None:
    """Run the channel scheduler daemon."""
    click.echo("Starting channel scheduler...")
    click.echo("Press Ctrl+C to stop")
    
    try:
        asyncio.run(run_scheduler())
    except KeyboardInterrupt:
        click.echo("\nScheduler stopped by user")


@cli.command()
@click.pass_context
def status(ctx: click.Context) -> None:
    """Show system status and queue statistics."""
    async def _status():
        orchestrator = get_orchestrator()
        await orchestrator.connect_redis()
        
        # Queue stats
        queue_key = f"autoclip:queue:{orchestrator.settings.queue.name}"
        queue_length = await orchestrator.redis_client.zcard(queue_key)
        
        # Processing stats
        processing_keys = await orchestrator.redis_client.keys("autoclip:processing:*")
        total_processing = 0
        for key in processing_keys:
            total_processing += await orchestrator.redis_client.scard(key)
        
        # Completed/failed stats
        completed = await orchestrator.redis_client.zcard("autoclip:completed")
        failed = await orchestrator.redis_client.zcard("autoclip:failed")
        
        click.echo("AutoClip Status")
        click.echo("=" * 40)
        click.echo(f"Queue length:     {queue_length}")
        click.echo(f"Currently processing: {total_processing}")
        click.echo(f"Completed (7d):   {completed}")
        click.echo(f"Failed (7d):      {failed}")
        
        # Worker info
        if processing_keys:
            click.echo("\nActive Workers:")
            for key in processing_keys:
                worker_id = key.split(":")[-1]
                jobs = await orchestrator.redis_client.smembers(key)
                click.echo(f"  {worker_id}: {len(jobs)} jobs")
        
        await orchestrator.close_redis()
    
    asyncio.run(_status())


@cli.command()
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=8000, type=int, help="Port to bind to")
@click.option("--reload", is_flag=True, help="Enable auto-reload")
@click.pass_context
def api(ctx: click.Context, host: str, port: int, reload: bool) -> None:
    """Start the AutoClip web API and dashboard."""
    try:
        import uvicorn
    except ImportError:
        click.echo("Error: uvicorn not installed. Install with: pip install uvicorn", err=True)
        sys.exit(1)
    
    click.echo(f"Starting AutoClip API on {host}:{port}")
    click.echo(f"Dashboard: http://{host}:{port}/")
    click.echo(f"API Docs: http://{host}:{port}/docs")
    
    uvicorn.run(
        "autoclip.api:app",
        host=host,
        port=port,
        reload=reload,
        log_level="info",
    )


@cli.command()
@click.pass_context
def init_config(ctx: click.Context) -> None:
    """Generate a default configuration file."""
    config = Settings()
    
    # Export to YAML
    import yaml
    from autoclip.config import Settings
    
    # Create example config
    example_config = {
        "app": {
            "name": "autoclip",
            "debug": False,
            "log_level": "INFO",
        },
        "storage": {
            "base_dir": "~/autoclip",
            "download_dir": "~/autoclip/downloads",
            "output_dir": "~/autoclip/output",
            "temp_dir": "~/autoclip/temp",
        },
        "pipeline": {
            "ingest": {
                "preferred_quality": "best[height<=1080]",
                "max_video_duration_seconds": 1800,
                "download_timeout": 300,
            },
            "scene_detection": {
                "threshold": 0.3,
                "min_scene_duration": 3.0,
                "max_scene_duration": 120.0,
                "min_viral_score": 0.3,
                "scoring_weights": {
                    "visual": 0.3,
                    "audio": 0.25,
                    "text": 0.15,
                    "engagement": 0.3,
                },
            },
            "smart_reframe": {
                "enabled": True,
                "tracker": "face",
                "smooth_factor": 0.3,
                "fallback_mode": "center_crop",
            },
            "clip_selection": {
                "max_clips_per_video": 5,
                "min_clip_duration": 10.0,
                "platform_durations": {
                    "youtube_shorts": 60,
                    "tiktok": 60,
                    "facebook_reels": 90,
                },
                "nms_iou_threshold": 0.3,
            },
            "captions": {
                "enabled": True,
                "whisper_model": "base",
                "whisper_device": "auto",
                "language": "auto",
                "word_level_timestamps": True,
                "profanity_filter": True,
            },
            "upload": {
                "max_concurrent_uploads": 2,
                "youtube": {
                    "privacy_status": "public",
                    "category_id": "24",
                    "tags": ["shorts", "viral", "clips", "autoclip"],
                },
                "facebook": {
                    "page_id": "",
                },
            },
        },
        "branding": {
            "watermark": {
                "enabled": False,
                "image_path": "",
                "position": "bottom_right",
                "opacity": 0.8,
                "scale": 0.15,
            },
            "intro_video": "",
            "outro_video": "",
        },
        "queue": {
            "redis_url": "redis://localhost:6379/0",
            "name": "autoclip_jobs",
            "pool_size": 10,
        },
        "scheduler": {
            "enabled": True,
            "check_interval_minutes": 15,
            "channels_file": "./config/channels.yaml",
            "max_videos_per_channel_per_run": 3,
        },
        "api": {
            "host": "0.0.0.0",
            "port": 8080,
        },
        "monitoring": {
            "prometheus_port": 9090,
            "health_check_interval": 30,
        },
    }
    
    output_path = Path("config.yaml")
    with open(output_path, "w") as f:
        yaml.dump(example_config, f, default_flow_style=False, sort_keys=False)
    
    click.echo(f"Generated default config: {output_path.absolute()}")
    click.echo("Edit this file and run with --config config.yaml")


@cli.command()
@click.pass_context
def version(ctx: click.Context) -> None:
    """Show version information."""
    from autoclip.config import AppConfig
    config = AppConfig()
    click.echo(f"AutoClip v{config.version}")


if __name__ == "__main__":
    cli()