"""
Pytest configuration and fixtures for AutoClip tests.
"""
import pytest
import asyncio
from pathlib import Path
import sys

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))


@pytest.fixture(scope="session")
def event_loop():
    """Create event loop for async tests."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def sample_video_metadata():
    """Create sample video metadata for testing."""
    from autoclip.models import VideoMetadata, VideoSource
    return VideoMetadata(
        source=VideoSource.YOUTUBE,
        source_url="https://youtube.com/watch?v=dQw4w9WgXcQ",
        title="Test Video",
        description="Test description",
        channel_id="UC123",
        channel_name="TestChannel",
        duration_seconds=300.0,
        width=1920,
        height=1080,
        fps=30.0,
    )


@pytest.fixture
def sample_scene(sample_video_metadata):
    """Create sample scene for testing."""
    from autoclip.models import Scene
    return Scene(
        video_id=sample_video_metadata.id,
        start_time=10.0,
        end_time=40.0,
        viral_score=0.8,
        visual_score=0.7,
        audio_score=0.9,
        text_score=0.5,
        engagement_score=0.8,
        face_detected=True,
        speech_detected=True,
    )


@pytest.fixture
def sample_clip(sample_video_metadata):
    """Create sample clip for testing."""
    from autoclip.models import Clip, Platform
    return Clip(
        video_id=sample_video_metadata.id,
        start_time=10.0,
        end_time=40.0,
        viral_score=0.75,
        platform=Platform.YOUTUBE_SHORTS,
    )


@pytest.fixture
def sample_job(sample_video_metadata):
    """Create sample pipeline job for testing."""
    from autoclip.models import PipelineJob, JobStatus
    job = PipelineJob()
    job.video_metadata = sample_video_metadata
    job.video_id = sample_video_metadata.id
    job.config_snapshot = {"source_url": sample_video_metadata.source_url}
    return job