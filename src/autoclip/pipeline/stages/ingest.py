"""
AutoClip Pipeline - Stage 1: Ingest
Download and validate videos from YouTube.
"""
from __future__ import annotations

import asyncio
import json
import logging
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Optional

import yt_dlp

from autoclip.config import get_settings
from autoclip.models import JobStatus, PipelineJob, VideoMetadata, VideoSource

logger = logging.getLogger(__name__)


class IngestStage:
    """Stage 1: Download video from YouTube and extract metadata."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        
    async def run(self) -> PipelineJob:
        """Execute the ingest stage."""
        self.job.status = JobStatus.DOWNLOADING
        self.job.current_stage = "ingest"
        self.job.progress_percent = 10.0
        
        try:
            # Download video
            video_meta = await self._download_video()
            self.job.video_metadata = video_meta
            self.job.video_id = video_meta.id
            
            # Validate video
            await self._validate_video(video_meta)
            
            # Update job status
            self.job.status = JobStatus.DOWNLOADED
            self.job.progress_percent = 20.0
            logger.info(f"Successfully downloaded video: {video_meta.title}")
            
        except Exception as e:
            self.job.status = JobStatus.FAILED
            self.job.error_message = f"Ingest failed: {str(e)}"
            logger.error(f"Ingest failed for job {self.job.id}: {e}")
            raise
        
        return self.job
    
    async def _download_video(self) -> VideoMetadata:
        """Download video using yt-dlp and return metadata."""
        url = self.job.config_snapshot.get("source_url", "")
        if not url:
            raise ValueError("No source URL provided in job config")
        
        download_dir = self.settings.storage.download_dir
        download_dir.mkdir(parents=True, exist_ok=True)
        
        # yt-dlp options
        ydl_opts = {
            "format": self.settings.pipeline.ingest.preferred_quality,
            "outtmpl": str(download_dir / "%(id)s.%(ext)s"),
            "writeinfojson": True,
            "writesubtitles": False,
            "writeautomaticsub": False,
            "noplaylist": True,
            "quiet": True,
            "no_warnings": True,
            "socket_timeout": self.settings.pipeline.ingest.download_timeout,
            "retries": 3,
            "fragment_retries": 3,
            "skip_unavailable_fragments": True,
        }
        
        # Run yt-dlp in thread pool to avoid blocking
        loop = asyncio.get_event_loop()
        info = await loop.run_in_executor(None, self._extract_info, url, ydl_opts)
        
        # Find downloaded file
        video_id = info.get("id", "")
        ext = info.get("ext", "mp4")
        file_path = download_dir / f"{video_id}.{ext}"
        
        if not file_path.exists():
            # Try to find the actual file
            for f in download_dir.glob(f"{video_id}.*"):
                if f.suffix in [".mp4", ".webm", ".mkv", ".mov"]:
                    file_path = f
                    break
        
        if not file_path.exists():
            raise FileNotFoundError(f"Downloaded video file not found: {file_path}")
        
        # Build metadata
        metadata = VideoMetadata(
            id=video_id,
            source=VideoSource.YOUTUBE,
            source_url=url,
            title=info.get("title", ""),
            description=info.get("description", ""),
            channel_id=info.get("channel_id", ""),
            channel_name=info.get("uploader", ""),
            duration_seconds=info.get("duration", 0.0),
            width=info.get("width", 0),
            height=info.get("height", 0),
            fps=info.get("fps", 0.0),
            file_path=file_path,
            file_size_bytes=file_path.stat().st_size if file_path.exists() else 0,
            extra={
                "view_count": info.get("view_count", 0),
                "like_count": info.get("like_count", 0),
                "upload_date": info.get("upload_date", ""),
                "tags": info.get("tags", []),
                "categories": info.get("categories", []),
            }
        )
        
        return metadata
    
    def _extract_info(self, url: str, ydl_opts: dict) -> dict:
        """Extract video info using yt-dlp (sync function for thread pool)."""
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            return ydl.extract_info(url, download=True)
    
    async def _validate_video(self, metadata: VideoMetadata) -> None:
        """Validate video meets requirements."""
        # Check duration
        max_duration = self.settings.pipeline.ingest.max_video_duration_seconds
        if metadata.duration_seconds > max_duration:
            raise ValueError(
                f"Video duration {metadata.duration_seconds}s exceeds maximum {max_duration}s"
            )
        
        # Check file exists and is readable
        if not metadata.file_path or not metadata.file_path.exists():
            raise FileNotFoundError(f"Video file not found: {metadata.file_path}")
        
        # Probe with ffprobe for accurate metadata
        probe = await self._ffprobe(metadata.file_path)
        if probe:
            metadata.width = probe.get("width", metadata.width)
            metadata.height = probe.get("height", metadata.height)
            metadata.fps = probe.get("fps", metadata.fps)
            metadata.duration_seconds = probe.get("duration", metadata.duration_seconds)
        
        # Validate it's landscape (16:9 or similar)
        if metadata.width > 0 and metadata.height > 0:
            aspect = metadata.width / metadata.height
            if aspect < 1.0:  # Already vertical
                logger.warning(f"Video is already vertical (aspect={aspect:.2f}), will still process")
    
    async def _ffprobe(self, file_path: Path) -> Optional[dict]:
        """Get video info using ffprobe."""
        try:
            cmd = [
                "ffprobe", "-v", "quiet",
                "-print_format", "json",
                "-show_streams", "-select_streams", "v:0",
                str(file_path)
            ]
            
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await proc.communicate()
            
            if proc.returncode != 0:
                logger.warning(f"ffprobe failed: {stderr.decode()}")
                return None
            
            data = json.loads(stdout.decode())
            if not data.get("streams"):
                return None
            
            stream = data["streams"][0]
            
            # Parse fps
            fps_str = stream.get("r_frame_rate", "0/1")
            num, den = map(int, fps_str.split("/"))
            fps = num / den if den > 0 else 0
            
            return {
                "width": stream.get("width", 0),
                "height": stream.get("height", 0),
                "fps": fps,
                "duration": float(stream.get("duration", 0)),
                "codec": stream.get("codec_name", ""),
            }
        except Exception as e:
            logger.warning(f"ffprobe error: {e}")
            return None


async def run_ingest(job: PipelineJob) -> PipelineJob:
    """Entry point for the ingest stage."""
    stage = IngestStage(job)
    return await stage.run()