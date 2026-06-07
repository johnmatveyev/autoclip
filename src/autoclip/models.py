"""
AutoClip Core Models
Data structures for the video processing pipeline.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any, Optional
from uuid import uuid4


class JobStatus(str, Enum):
    """Pipeline job status states."""
    PENDING = "pending"
    QUEUED = "queued"
    DOWNLOADING = "downloading"
    DOWNLOADED = "downloaded"
    SCENE_DETECTING = "scene_detecting"
    SCENES_DETECTED = "scenes_detected"
    REFRAMING = "reframing"
    REFRAMED = "reframed"
    SELECTING_CLIPS = "selecting_clips"
    CLIPS_SELECTED = "clips_selected"
    CAPTIONING = "captioning"
    CAPTIONED = "captioned"
    UPLOADING = "uploading"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class Platform(str, Enum):
    """Supported social media platforms."""
    YOUTUBE_SHORTS = "youtube_shorts"
    TIKTOK = "tiktok"
    FACEBOOK_REELS = "facebook_reels"


class VideoSource(str, Enum):
    """Source of the input video."""
    YOUTUBE = "youtube"
    LOCAL = "local"
    URL = "url"


@dataclass
class VideoMetadata:
    """Metadata for a source video."""
    id: str = field(default_factory=lambda: str(uuid4()))
    source: VideoSource = VideoSource.YOUTUBE
    source_url: str = ""
    title: str = ""
    description: str = ""
    channel_id: str = ""
    channel_name: str = ""
    duration_seconds: float = 0.0
    width: int = 0
    height: int = 0
    fps: float = 0.0
    file_path: Optional[Path] = None
    file_size_bytes: int = 0
    downloaded_at: Optional[datetime] = None
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class Scene:
    """A detected scene/segment within a video."""
    id: str = field(default_factory=lambda: str(uuid4()))
    video_id: str = ""
    start_time: float = 0.0
    end_time: float = 0.0
    duration: float = 0.0
    
    # Visual features
    visual_score: float = 0.0
    dominant_colors: list[str] = field(default_factory=list)
    motion_intensity: float = 0.0
    face_detected: bool = False
    face_tracks: list[dict] = field(default_factory=list)  # [{bbox, confidence, frames}]
    object_detected: bool = False
    objects: list[dict] = field(default_factory=list)
    
    # Audio features
    audio_score: float = 0.0
    avg_volume: float = 0.0
    speech_detected: bool = False
    music_detected: bool = False
    silence_ratio: float = 0.0
    
    # Text features (OCR/captions)
    text_score: float = 0.0
    detected_text: list[str] = field(default_factory=list)
    
    # Engagement prediction
    engagement_score: float = 0.0
    viral_score: float = 0.0  # Combined weighted score
    
    # Selection metadata
    selected: bool = False
    clip_id: Optional[str] = None
    
    def __post_init__(self):
        self.duration = self.end_time - self.start_time


@dataclass
class Clip:
    """A selected clip ready for processing."""
    id: str = field(default_factory=lambda: str(uuid4()))
    video_id: str = ""
    scene_ids: list[str] = field(default_factory=list)
    start_time: float = 0.0
    end_time: float = 0.0
    duration: float = 0.0
    viral_score: float = 0.0
    platform: Platform = Platform.YOUTUBE_SHORTS
    
    # Reframe data
    reframe_data: Optional[dict] = None  # Crop coordinates per frame
    reframe_mode: str = "smart"  # smart, center, blur_padding
    
    # Caption data
    caption_segments: list[dict] = field(default_factory=list)  # [{text, start, end, words}]
    caption_style: str = "default"
    
    # Output
    output_path: Optional[Path] = None
    output_width: int = 1080
    output_height: int = 1920
    file_size_bytes: int = 0
    
    # Upload
    upload_status: dict[str, str] = field(default_factory=dict)  # platform -> status
    upload_ids: dict[str, str] = field(default_factory=dict)     # platform -> post_id
    upload_urls: dict[str, str] = field(default_factory=dict)    # platform -> url
    uploaded_at: dict[str, datetime] = field(default_factory=dict)
    
    created_at: datetime = field(default_factory=datetime.utcnow)
    processed_at: Optional[datetime] = None
    
    def __post_init__(self):
        self.duration = self.end_time - self.start_time


@dataclass
class PipelineJob:
    """A complete pipeline job tracking all stages."""
    id: str = field(default_factory=lambda: str(uuid4()))
    video_id: str = ""
    video_metadata: Optional[VideoMetadata] = None
    status: JobStatus = JobStatus.PENDING
    
    # Stage outputs
    scenes: list[Scene] = field(default_factory=list)
    clips: list[Clip] = field(default_factory=list)
    
    # Progress tracking
    current_stage: str = ""
    progress_percent: float = 0.0
    error_message: Optional[str] = None
    retry_count: int = 0
    
    # Timing
    created_at: datetime = field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    
    # Config snapshot
    config_snapshot: dict[str, Any] = field(default_factory=dict)


@dataclass
class UploadResult:
    """Result of uploading a clip to a platform."""
    success: bool
    platform: Platform
    clip_id: str
    post_id: Optional[str] = None
    url: Optional[str] = None
    error: Optional[str] = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class CaptionSegment:
    """A single caption segment with word-level timing."""
    text: str
    start: float
    end: float
    words: list[dict] = field(default_factory=list)  # [{word, start, end, confidence}]