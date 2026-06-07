"""
AutoClip Scheduler
Periodically checks YouTube channels for new videos and enqueues processing jobs.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

import yaml

from autoclip.config import get_settings
from autoclip.models import PipelineJob, VideoSource
from autoclip.pipeline.orchestrator import PipelineOrchestrator

logger = logging.getLogger(__name__)


class ChannelConfig:
    """Configuration for a monitored YouTube channel."""
    
    def __init__(self, data: dict):
        self.channel_id: str = data.get("channel_id", "")
        self.channel_name: str = data.get("channel_name", "")
        self.channel_url: str = data.get("channel_url", "")
        self.enabled: bool = data.get("enabled", True)
        self.max_videos_per_run: int = data.get("max_videos_per_run", 3)
        self.min_duration_seconds: int = data.get("min_duration_seconds", 60)
        self.max_duration_seconds: int = data.get("max_duration_seconds", 600)
        self.target_platforms: list[str] = data.get("target_platforms", ["youtube_shorts"])
        self.priority: int = data.get("priority", 100)
        self.custom_tags: list[str] = data.get("custom_tags", [])
        self.last_checked: Optional[datetime] = None
        self.last_video_id: Optional[str] = None
    
    @classmethod
    def from_file(cls, path: Path) -> list["ChannelConfig"]:
        """Load channel configs from YAML file."""
        if not path.exists():
            return []
        
        with open(path) as f:
            data = yaml.safe_load(f) or {}
        
        channels = []
        for item in data.get("channels", []):
            channels.append(cls(item))
        
        return channels
    
    def to_dict(self) -> dict:
        return {
            "channel_id": self.channel_id,
            "channel_name": self.channel_name,
            "channel_url": self.channel_url,
            "enabled": self.enabled,
            "max_videos_per_run": self.max_videos_per_run,
            "min_duration_seconds": self.min_duration_seconds,
            "max_duration_seconds": self.max_duration_seconds,
            "target_platforms": self.target_platforms,
            "priority": self.priority,
            "custom_tags": self.custom_tags,
            "last_checked": self.last_checked.isoformat() if self.last_checked else None,
            "last_video_id": self.last_video_id,
        }


class ChannelScheduler:
    """Schedules periodic checks of YouTube channels for new content."""
    
    def __init__(self):
        self.settings = get_settings()
        self.orchestrator = PipelineOrchestrator()
        self.channels: list[ChannelConfig] = []
        self.channels_file = Path(self.settings.scheduler.channels_file)
        self._running = False
        self._task: Optional[asyncio.Task] = None
    
    async def load_channels(self) -> None:
        """Load channel configurations from file."""
        self.channels = ChannelConfig.from_file(self.channels_file)
        logger.info(f"Loaded {len(self.channels)} channel configurations")
    
    async def save_channels(self) -> None:
        """Save channel configurations to file."""
        self.channels_file.parent.mkdir(parents=True, exist_ok=True)
        
        data = {
            "channels": [c.to_dict() for c in self.channels],
            "updated_at": datetime.utcnow().isoformat(),
        }
        
        with open(self.channels_file, "w") as f:
            yaml.dump(data, f, default_flow_style=False)
    
    async def start(self) -> None:
        """Start the scheduler."""
        if self._running:
            return
        
        await self.load_channels()
        self._running = True
        self._task = asyncio.create_task(self._run_loop())
        logger.info("Channel scheduler started")
    
    async def stop(self) -> None:
        """Stop the scheduler."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Channel scheduler stopped")
    
    async def _run_loop(self) -> None:
        """Main scheduler loop."""
        while self._running:
            try:
                await self.check_all_channels()
            except Exception as e:
                logger.error(f"Scheduler error: {e}")
            
            # Wait for next check interval
            interval = self.settings.scheduler.check_interval_minutes * 60
            await asyncio.sleep(interval)
    
    async def check_all_channels(self) -> None:
        """Check all enabled channels for new videos."""
        if not self.channels:
            logger.warning("No channels configured")
            return
        
        for channel in self.channels:
            if not channel.enabled:
                continue
            
            try:
                await self.check_channel(channel)
            except Exception as e:
                logger.error(f"Error checking channel {channel.channel_name}: {e}")
            
            # Small delay between channels to avoid rate limits
            await asyncio.sleep(2)
        
        # Save updated channel states
        await self.save_channels()
    
    async def check_channel(self, channel: ChannelConfig) -> None:
        """Check a single channel for new videos."""
        logger.info(f"Checking channel: {channel.channel_name} ({channel.channel_id})")
        
        # Use yt-dlp to get channel videos
        new_videos = await self._fetch_channel_videos(channel)
        
        if not new_videos:
            logger.debug(f"No new videos for {channel.channel_name}")
            channel.last_checked = datetime.utcnow()
            return
        
        # Filter by duration and limit count
        filtered_videos = [
            v for v in new_videos
            if channel.min_duration_seconds <= v.get("duration", 0) <= channel.max_duration_seconds
        ][:channel.max_videos_per_run]
        
        if not filtered_videos:
            logger.debug(f"No videos matching criteria for {channel.channel_name}")
            channel.last_checked = datetime.utcnow()
            return
        
        # Enqueue jobs for each new video
        for video in filtered_videos:
            await self._enqueue_video_job(channel, video)
        
        # Update last checked
        channel.last_checked = datetime.utcnow()
        if filtered_videos:
            channel.last_video_id = filtered_videos[0].get("id")
        
        logger.info(f"Enqueued {len(filtered_videos)} videos from {channel.channel_name}")
    
    async def _fetch_channel_videos(self, channel: ChannelConfig) -> list[dict]:
        """Fetch recent videos from a YouTube channel using yt-dlp."""
        import yt_dlp
        
        # Determine channel URL
        url = channel.channel_url
        if not url and channel.channel_id:
            url = f"https://www.youtube.com/channel/{channel.channel_id}"
        elif not url and channel.channel_name:
            url = f"https://www.youtube.com/@{channel.channel_name}"
        
        if not url:
            logger.warning(f"No URL or ID for channel {channel.channel_name}")
            return []
        
        ydl_opts = {
            "extract_flat": "in_playlist",
            "quiet": True,
            "no_warnings": True,
            "playlistend": 50,  # Check last 50 videos
            "skip_download": True,
        }
        
        try:
            loop = asyncio.get_event_loop()
            
            def _extract():
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    return ydl.extract_info(url, download=False)
            
            result = await loop.run_in_executor(None, _extract)
            
            if not result or "entries" not in result:
                return []
            
            videos = []
            for entry in result["entries"]:
                if not entry:
                    continue
                
                video_id = entry.get("id")
                if not video_id:
                    continue
                
                # Skip if we've already processed this video
                if channel.last_video_id and video_id == channel.last_video_id:
                    break  # Videos are in reverse chronological order
                
                videos.append({
                    "id": video_id,
                    "title": entry.get("title", ""),
                    "url": f"https://www.youtube.com/watch?v={video_id}",
                    "duration": entry.get("duration", 0),
                    "channel_id": channel.channel_id,
                    "channel_name": channel.channel_name,
                })
            
            return videos
            
        except Exception as e:
            logger.error(f"Failed to fetch videos for {channel.channel_name}: {e}")
            return []
    
    async def _enqueue_video_job(self, channel: ChannelConfig, video: dict) -> None:
        """Create and enqueue a pipeline job for a video."""
        job = PipelineOrchestrator.create_job_from_url(
            url=video["url"],
            platform=channel.target_platforms[0] if channel.target_platforms else "youtube_shorts",
            priority=channel.priority,
            config_overrides={
                "channel_id": channel.channel_id,
                "channel_name": channel.channel_name,
                "custom_tags": channel.custom_tags,
                "target_platforms": channel.target_platforms,
            }
        )
        
        # Set video metadata
        from autoclip.models import VideoMetadata, VideoSource
        job.video_metadata = VideoMetadata(
            id=video["id"],
            source=VideoSource.YOUTUBE,
            source_url=video["url"],
            title=video["title"],
            channel_id=video["channel_id"],
            channel_name=video["channel_name"],
            duration_seconds=video.get("duration", 0),
        )
        job.video_id = video["id"]
        
        await self.orchestrator.enqueue_job(job)
    
    async def add_channel(self, channel: ChannelConfig) -> None:
        """Add a new channel to monitor."""
        # Check for duplicates
        for existing in self.channels:
            if existing.channel_id == channel.channel_id:
                # Update existing
                existing.enabled = channel.enabled
                existing.max_videos_per_run = channel.max_videos_per_run
                existing.target_platforms = channel.target_platforms
                existing.priority = channel.priority
                logger.info(f"Updated channel: {channel.channel_name}")
                await self.save_channels()
                return
        
        self.channels.append(channel)
        logger.info(f"Added channel: {channel.channel_name}")
        await self.save_channels()
    
    async def remove_channel(self, channel_id: str) -> bool:
        """Remove a channel from monitoring."""
        for i, channel in enumerate(self.channels):
            if channel.channel_id == channel_id:
                self.channels.pop(i)
                logger.info(f"Removed channel: {channel_id}")
                await self.save_channels()
                return True
        return False
    
    async def trigger_check_now(self) -> None:
        """Manually trigger a check of all channels."""
        logger.info("Manual channel check triggered")
        await self.check_all_channels()


# Global scheduler instance
_scheduler: Optional[ChannelScheduler] = None


def get_scheduler() -> ChannelScheduler:
    """Get or create the global scheduler."""
    global _scheduler
    if _scheduler is None:
        _scheduler = ChannelScheduler()
    return _scheduler


async def run_scheduler() -> None:
    """Run the scheduler (for CLI/daemon mode)."""
    scheduler = get_scheduler()
    await scheduler.start()
    
    try:
        # Keep running until cancelled
        while True:
            await asyncio.sleep(3600)  # Sleep 1 hour, wake up to check _running
    except asyncio.CancelledError:
        await scheduler.stop()