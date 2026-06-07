"""
AutoClip Tests
Basic tests for the pipeline components.
"""
import pytest
from pathlib import Path
import sys

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from autoclip.models import (
    JobStatus, Platform, VideoSource, VideoMetadata, Scene, Clip, PipelineJob
)
from autoclip.config import Settings, AppConfig, PipelineConfig, StorageConfig


class TestModels:
    """Test data models."""
    
    def test_job_status_enum(self):
        assert JobStatus.PENDING == "pending"
        assert JobStatus.COMPLETED == "completed"
        assert JobStatus.FAILED == "failed"
    
    def test_platform_enum(self):
        assert Platform.YOUTUBE_SHORTS == "youtube_shorts"
        assert Platform.TIKTOK == "tiktok"
        assert Platform.FACEBOOK_REELS == "facebook_reels"
    
    def test_video_metadata_creation(self):
        meta = VideoMetadata(
            source=VideoSource.YOUTUBE,
            source_url="https://youtube.com/watch?v=test",
            title="Test Video",
            duration_seconds=120.0,
            width=1920,
            height=1080,
        )
        assert meta.id is not None
        assert meta.source == VideoSource.YOUTUBE
        assert meta.duration_seconds == 120.0
    
    def test_scene_creation(self):
        scene = Scene(
            video_id="test123",
            start_time=0.0,
            end_time=30.0,
            viral_score=0.8,
        )
        assert scene.duration == 30.0
        assert scene.viral_score == 0.8
    
    def test_clip_creation(self):
        clip = Clip(
            video_id="test123",
            start_time=10.0,
            end_time=40.0,
            viral_score=0.75,
            platform=Platform.YOUTUBE_SHORTS,
        )
        assert clip.duration == 30.0
        assert clip.platform == Platform.YOUTUBE_SHORTS
    
    def test_pipeline_job_creation(self):
        job = PipelineJob()
        assert job.id is not None
        assert job.status == JobStatus.PENDING
        assert job.scenes == []
        assert job.clips == []


class TestConfig:
    """Test configuration loading."""
    
    def test_settings_creation(self):
        settings = Settings()
        assert settings.app.name == "autoclip"
        assert settings.storage.base_dir == Path("~/autoclip").expanduser()
    
    def test_pipeline_config(self):
        config = PipelineConfig()
        assert config.scene_detection.threshold == 0.3
        assert config.clip_selection.max_clips_per_video == 5
    
    def test_storage_config(self):
        config = StorageConfig()
        assert config.max_disk_usage_gb == 50
        assert config.cleanup_after_days == 7


class TestPipelineConfig:
    """Test pipeline configuration values."""
    
    def test_scene_detection_weights_sum(self):
        settings = Settings()
        weights = settings.pipeline.scene_detection.scoring_weights
        total = sum(weights.values())
        # Should sum to approximately 1.0
        assert 0.99 <= total <= 1.01
    
    def test_platform_durations(self):
        settings = Settings()
        durations = settings.pipeline.clip_selection.platform_durations
        assert durations["youtube_shorts"] == 60
        assert durations["tiktok"] == 60
        assert durations["facebook_reels"] == 90


if __name__ == "__main__":
    pytest.main([__file__, "-v"])