"""
AutoClip Pipeline - Stage 5: Caption Generation
Transcribe audio with Whisper and generate styled captions.
"""
from __future__ import annotations

import asyncio
import json
import logging
import tempfile
from pathlib import Path
from typing import Any, Optional

import whisper

from autoclip.config import get_settings
from autoclip.models import CaptionSegment, Clip, JobStatus, PipelineJob, Platform

logger = logging.getLogger(__name__)


class CaptionStage:
    """Stage 5: Generate captions using Whisper and prepare for burn-in."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        self.config = self.settings.pipeline.captions
        self._whisper_model = None
    
    def _get_whisper_model(self):
        """Lazy-load Whisper model."""
        if self._whisper_model is None:
            device = self.config.whisper_device
            if device == "auto":
                import torch
                device = "cuda" if torch.cuda.is_available() else "mps" if torch.backends.mps.is_available() else "cpu"
            
            logger.info(f"Loading Whisper model: {self.config.whisper_model} on {device}")
            self._whisper_model = whisper.load_model(self.config.whisper_model, device=device)
        return self._whisper_model
    
    async def run(self) -> PipelineJob:
        """Execute caption generation for all clips."""
        if not self.config.enabled:
            logger.info("Captions disabled")
            self.job.status = JobStatus.CAPTIONED
            self.job.progress_percent = 75.0
            return self.job
        
        self.job.status = JobStatus.CAPTIONING
        self.job.current_stage = "captioning"
        self.job.progress_percent = 65.0
        
        if not self.job.clips:
            logger.warning("No clips to caption")
            self.job.status = JobStatus.CAPTIONED
            self.job.progress_percent = 75.0
            return self.job
        
        for i, clip in enumerate(self.job.clips):
            self.job.progress_percent = 65.0 + (i / len(self.job.clips)) * 10.0
            await self._generate_captions(clip)
        
        self.job.status = JobStatus.CAPTIONED
        self.job.progress_percent = 75.0
        logger.info(f"Generated captions for {len(self.job.clips)} clips")
        return self.job
    
    async def _generate_captions(self, clip: Clip) -> None:
        """Generate captions for a single clip."""
        if not self.job.video_metadata or not self.job.video_metadata.file_path:
            logger.warning(f"No source video for clip {clip.id}")
            return
        
        video_path = self.job.video_metadata.file_path
        
        try:
            # Extract audio segment
            audio_path = await self._extract_audio(video_path, clip.start_time, clip.end_time)
            
            # Transcribe with Whisper
            segments = await self._transcribe(audio_path)
            
            # Convert to caption segments with word-level timing
            caption_segments = self._process_segments(segments, clip.start_time)
            
            # Apply profanity filter if enabled
            if self.config.profanity_filter:
                caption_segments = self._filter_profanity(caption_segments)
            
            # Get platform-specific style
            style = self.settings.get_caption_style(clip.platform.value)
            
            clip.caption_segments = [
                {
                    "text": seg.text,
                    "start": seg.start,
                    "end": seg.end,
                    "words": seg.words,
                }
                for seg in caption_segments
            ]
            clip.caption_style = style.get("style_name", "default")
            
            # Cleanup
            Path(audio_path).unlink(missing_ok=True)
            
        except Exception as e:
            logger.error(f"Caption generation failed for clip {clip.id}: {e}")
            clip.caption_segments = []
    
    async def _extract_audio(self, video_path: Path, start: float, end: float) -> str:
        """Extract audio segment to WAV file."""
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as f:
            audio_path = f.name
        
        duration = end - start
        cmd = [
            "ffmpeg", "-ss", str(start), "-t", str(duration),
            "-i", str(video_path), "-vn", "-acodec", "pcm_s16le", 
            "-ar", "16000", "-ac", "1", audio_path, "-y"
        ]
        
        proc = await asyncio.create_subprocess_exec(*cmd)
        await proc.communicate()
        
        return audio_path
    
    async def _transcribe(self, audio_path: str) -> list[dict]:
        """Transcribe audio using Whisper."""
        model = self._get_whisper_model()
        
        # Run in thread pool (Whisper is CPU/GPU bound)
        loop = asyncio.get_event_loop()
        
        def _transcribe():
            result = model.transcribe(
                audio_path,
                language=None if self.config.language == "auto" else self.config.language,
                word_timestamps=self.config.word_level_timestamps,
                verbose=False,
            )
            return result.get("segments", [])
        
        return await loop.run_in_executor(None, _transcribe)
    
    def _process_segments(self, segments: list[dict], clip_start: float) -> list[CaptionSegment]:
        """Process Whisper segments into caption segments."""
        caption_segments = []
        
        for seg in segments:
            # Adjust timestamps relative to clip start
            start = seg["start"] + clip_start
            end = seg["end"] + clip_start
            
            # Extract word-level timestamps if available
            words = []
            if "words" in seg:
                for w in seg["words"]:
                    words.append({
                        "word": w["word"],
                        "start": w["start"] + clip_start,
                        "end": w["end"] + clip_start,
                        "confidence": w.get("probability", 1.0),
                    })
            
            caption_segments.append(CaptionSegment(
                text=seg["text"].strip(),
                start=start,
                end=end,
                words=words,
            ))
        
        return caption_segments
    
    def _filter_profanity(self, segments: list[CaptionSegment]) -> list[CaptionSegment]:
        """Simple profanity filter (replace with ***)"""
        # Basic word list - in production use better library
        profanity = {"fuck", "shit", "bitch", "ass", "damn", "hell"}
        
        filtered = []
        for seg in segments:
            words = seg.text.split()
            filtered_words = []
            for w in words:
                clean = w.lower().strip(".,!?;:")
                if clean in profanity:
                    filtered_words.append("*" * len(w))
                else:
                    filtered_words.append(w)
            
            filtered.append(CaptionSegment(
                text=" ".join(filtered_words),
                start=seg.start,
                end=seg.end,
                words=seg.words,
            ))
        
        return filtered


async def run_captioning(job: PipelineJob) -> PipelineJob:
    """Entry point for caption generation stage."""
    stage = CaptionStage(job)
    return await stage.run()