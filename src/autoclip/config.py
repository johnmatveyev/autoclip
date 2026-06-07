"""
AutoClip Configuration Management
Uses Pydantic Settings for type-safe config loading from YAML + environment variables.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


# ============================================================================
# Nested Configuration Models
# ============================================================================

class StorageConfig(BaseModel):
    download_dir: Path = Path("./data/downloads")
    temp_dir: Path = Path("./data/temp")
    output_dir: Path = Path("./data/output")
    clips_dir: Path = Path("./data/clips")
    max_disk_usage_gb: int = 50

    @field_validator("*", mode="before")
    @classmethod
    def expand_paths(cls, v: Any) -> Any:
        if isinstance(v, str):
            return Path(v).expanduser().resolve()
        return v


class IngestConfig(BaseModel):
    max_video_duration_seconds: int = 7200
    preferred_quality: str = "bestvideo+bestaudio/best"
    download_timeout: int = 300


class SceneDetectionConfig(BaseModel):
    min_scene_duration: float = 1.5
    max_scene_duration: float = 120.0
    threshold: float = 27.0
    min_scene_length: int = 15
    scoring_weights: dict[str, float] = Field(
        default_factory=lambda: {
            "visual": 0.35,
            "audio": 0.25,
            "text": 0.25,
            "engagement": 0.15,
        }
    )
    min_viral_score: float = 0.45

    @field_validator("scoring_weights")
    @classmethod
    def validate_weights_sum(cls, v: dict[str, float]) -> dict[str, float]:
        total = sum(v.values())
        if abs(total - 1.0) > 0.001:
            raise ValueError(f"Scoring weights must sum to 1.0, got {total}")
        return v


class SmartReframeConfig(BaseModel):
    enabled: bool = True
    tracker: Literal["mediapipe_yolo", "mediapipe_only", "center_only"] = "mediapipe_yolo"
    smooth_factor: float = 0.15
    fallback_mode: Literal["blur_padding", "letterbox", "crop_only"] = "blur_padding"
    blur_strength: int = 30
    max_crop_shift_per_frame: float = 0.05


class ClipSelectionConfig(BaseModel):
    max_clips_per_video: int = 5
    platform_durations: dict[str, int] = Field(
        default_factory=lambda: {
            "youtube_shorts": 60,
            "tiktok": 180,
            "facebook_reels": 90,
        }
    )
    min_clip_duration: int = 15
    max_clip_duration: int = 180
    nms_iou_threshold: float = 0.3
    diversity_weight: float = 0.2


class CaptionsConfig(BaseModel):
    enabled: bool = True
    whisper_model: Literal["tiny", "base", "small", "medium", "large-v3"] = "base"
    whisper_device: Literal["auto", "cpu", "cuda", "mps"] = "auto"
    language: str = "auto"
    word_level_timestamps: bool = True
    profanity_filter: bool = True


class YouTubeUploadConfig(BaseModel):
    privacy_status: Literal["public", "unlisted", "private"] = "public"
    category_id: str = "22"
    tags: list[str] = Field(default_factory=lambda: ["shorts", "viral", "clips"])


class TikTokUploadConfig(BaseModel):
    privacy_level: Literal[
        "PUBLIC_TO_EVERYONE", "MUTUAL_FOLLOW_FRIENDS", "FOLLOWER_OF_CREATOR", "SELF_ONLY"
    ] = "PUBLIC_TO_EVERYONE"
    disable_duet: bool = False
    disable_stitch: bool = False


class FacebookUploadConfig(BaseModel):
    page_id: str = ""
    instagram_business_account_id: str = ""


class UploadConfig(BaseModel):
    max_concurrent_uploads: int = 2
    retry_attempts: int = 3
    retry_backoff_base: int = 5
    youtube: YouTubeUploadConfig = Field(default_factory=YouTubeUploadConfig)
    tiktok: TikTokUploadConfig = Field(default_factory=TikTokUploadConfig)
    facebook: FacebookUploadConfig = Field(default_factory=FacebookUploadConfig)


class PipelineConfig(BaseModel):
    ingest: IngestConfig = Field(default_factory=IngestConfig)
    scene_detection: SceneDetectionConfig = Field(default_factory=SceneDetectionConfig)
    smart_reframe: SmartReframeConfig = Field(default_factory=SmartReframeConfig)
    clip_selection: ClipSelectionConfig = Field(default_factory=ClipSelectionConfig)
    captions: CaptionsConfig = Field(default_factory=CaptionsConfig)
    upload: UploadConfig = Field(default_factory=UploadConfig)


class QueueConfig(BaseModel):
    redis_url: str = "redis://localhost:6379/0"
    pool_size: int = 5
    max_overflow: int = 10


class APIConfig(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8000
    workers: int = 1
    cors_origins: list[str] = Field(
        default_factory=lambda: ["http://localhost:3000", "http://localhost:5173"]
    )
    rate_limit: str = "100/minute"


class SchedulerConfig(BaseModel):
    enabled: bool = True
    check_interval_minutes: int = 15
    channels_file: Path = Path("./config/channels.yaml")
    max_videos_per_channel_per_run: int = 3

    @field_validator("channels_file", mode="before")
    @classmethod
    def expand_path(cls, v: Any) -> Any:
        if isinstance(v, str):
            return Path(v).expanduser().resolve()
        return v


class MonitoringConfig(BaseModel):
    prometheus_port: int = 9090
    health_check_interval: int = 30


class AppConfig(BaseModel):
    name: str = "autoclip"
    version: str = "0.1.0"
    debug: bool = False
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_format: Literal["json", "console"] = "json"


# ============================================================================
# Main Settings Class
# ============================================================================

class Settings(BaseSettings):
    """Main application settings loaded from YAML + environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="AUTOCLIP_",
        env_nested_delimiter="__",
        case_sensitive=False,
        extra="ignore",
    )

    app: AppConfig = Field(default_factory=AppConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    pipeline: PipelineConfig = Field(default_factory=PipelineConfig)
    queue: QueueConfig = Field(default_factory=QueueConfig)
    api: APIConfig = Field(default_factory=APIConfig)
    scheduler: SchedulerConfig = Field(default_factory=SchedulerConfig)
    monitoring: MonitoringConfig = Field(default_factory=MonitoringConfig)

    # Platform-specific configs (loaded from platforms.yaml)
    platforms: dict[str, Any] = Field(default_factory=dict)
    caption_styles: dict[str, Any] = Field(default_factory=dict)
    branding: dict[str, Any] = Field(default_factory=dict)
    channels: dict[str, Any] = Field(default_factory=dict)

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._load_yaml_configs()

    def _load_yaml_configs(self) -> None:
        """Load additional YAML configs that don't map directly to env vars."""
        config_dir = Path(__file__).parent.parent.parent / "config"

        # Load platforms.yaml
        platforms_file = config_dir / "platforms.yaml"
        if platforms_file.exists():
            with open(platforms_file) as f:
                self.platforms = yaml.safe_load(f) or {}

        # Load caption styles
        captions_file = config_dir / "styles" / "captions.yaml"
        if captions_file.exists():
            with open(captions_file) as f:
                self.caption_styles = yaml.safe_load(f) or {}

        # Load branding
        branding_file = config_dir / "styles" / "branding.yaml"
        if branding_file.exists():
            with open(branding_file) as f:
                self.branding = yaml.safe_load(f) or {}

        # Load channels
        channels_file = config_dir / "channels.yaml"
        if channels_file.exists():
            with open(channels_file) as f:
                self.channels = yaml.safe_load(f) or {}

    def get_platform_config(self, platform: str) -> dict[str, Any]:
        """Get platform-specific configuration."""
        return self.platforms.get(platform, {})

    def get_caption_style(self, platform: str) -> dict[str, Any]:
        """Get caption style for a platform, with global fallback."""
        styles = self.caption_styles
        global_style = styles.get("global", {})
        platform_style = styles.get(platform, {})

        # Merge global + platform overrides
        result = {**global_style}
        if "overrides" in platform_style:
            result.update(platform_style["overrides"])
        return result

    def ensure_directories(self) -> None:
        """Create all required directories."""
        for path in [
            self.storage.download_dir,
            self.storage.temp_dir,
            self.storage.output_dir,
            self.storage.clips_dir,
        ]:
            path.mkdir(parents=True, exist_ok=True)


# ============================================================================
# Singleton Instance
# ============================================================================

_settings: Settings | None = None


def get_settings() -> Settings:
    """Get the global settings instance (singleton)."""
    global _settings
    if _settings is None:
        _settings = Settings()
        _settings.ensure_directories()
    return _settings


def reload_settings() -> Settings:
    """Reload settings from disk (useful for testing)."""
    global _settings
    _settings = Settings()
    _settings.ensure_directories()
    return _settings
