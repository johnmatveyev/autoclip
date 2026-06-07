"""
AutoClip Pipeline - Stage 4: Clip Selection
Select best clips per platform with diversity and NMS.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from autoclip.config import get_settings
from autoclip.models import Clip, JobStatus, PipelineJob, Platform

logger = logging.getLogger(__name__)


class ClipSelectionStage:
    """Stage 4: Select best clips for each platform."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        self.config = self.settings.pipeline.clip_selection
    
    async def run(self) -> PipelineJob:
        """Execute clip selection."""
        self.job.status = JobStatus.SELECTING_CLIPS
        self.job.current_stage = "clip_selection"
        self.job.progress_percent = 55.0
        
        if not self.job.scenes:
            logger.warning("No scenes available for clip selection")
            self.job.status = JobStatus.CLIPS_SELECTED
            return self.job
        
        # Create candidate clips from high-scoring scenes
        candidates = self._create_candidates()
        
        # Select clips for each platform
        selected_clips = []
        for platform in Platform:
            platform_clips = self._select_for_platform(candidates, platform)
            selected_clips.extend(platform_clips)
        
        # Deduplicate across platforms (NMS)
        final_clips = self._non_max_suppression(selected_clips)
        
        self.job.clips = final_clips[:self.config.max_clips_per_video]
        self.job.status = JobStatus.CLIPS_SELECTED
        self.job.progress_percent = 65.0
        
        logger.info(f"Selected {len(self.job.clips)} clips across platforms")
        return self.job
    
    def _create_candidates(self) -> list[Clip]:
        """Create candidate clips from scored scenes."""
        candidates = []
        
        for scene in self.job.scenes:
            if scene.viral_score < self.config.min_viral_score:
                continue
            
            # Create clip matching scene boundaries
            clip = Clip(
                video_id=self.job.video_metadata.id,
                scene_ids=[scene.id],
                start_time=scene.start_time,
                end_time=scene.end_time,
                viral_score=scene.viral_score,
                platform=Platform.YOUTUBE_SHORTS,  # Default, will be overridden
            )
            candidates.append(clip)
        
        # Sort by viral score descending
        candidates.sort(key=lambda c: c.viral_score, reverse=True)
        return candidates
    
    def _select_for_platform(self, candidates: list[Clip], platform: Platform) -> list[Clip]:
        """Select best clips for a specific platform."""
        max_duration = self.config.platform_durations.get(platform.value, 60)
        min_duration = self.config.min_clip_duration
        
        selected = []
        used_time_ranges = []  # For diversity
        
        for candidate in candidates:
            if len(selected) >= self.config.max_clips_per_video:
                break
            
            duration = candidate.duration
            
            # Check duration constraints
            if duration < min_duration:
                # Try to extend by merging with adjacent scenes
                continue
            if duration > max_duration:
                # Trim to max duration (center the best part)
                candidate = self._trim_clip(candidate, max_duration)
                duration = max_duration
            
            # Check diversity (temporal NMS)
            if not self._is_diverse(candidate, used_time_ranges):
                continue
            
            # Assign platform
            candidate.platform = platform
            selected.append(candidate)
            used_time_ranges.append((candidate.start_time, candidate.end_time))
        
        return selected
    
    def _trim_clip(self, clip: Clip, max_duration: float) -> Clip:
        """Trim clip to max duration, keeping highest-scoring portion."""
        # For now, just center-crop the time range
        excess = clip.duration - max_duration
        clip.start_time += excess / 2
        clip.end_time = clip.start_time + max_duration
        clip.duration = max_duration
        return clip
    
    def _is_diverse(self, clip: Clip, used_ranges: list[tuple]) -> bool:
        """Check if clip is sufficiently different from already selected."""
        for used_start, used_end in used_ranges:
            # Calculate IoU (Intersection over Union)
            intersection = max(0, min(clip.end_time, used_end) - max(clip.start_time, used_start))
            union = max(clip.end_time, used_end) - min(clip.start_time, used_start)
            iou = intersection / union if union > 0 else 0
            
            if iou > self.config.nms_iou_threshold:
                return False
        return True
    
    def _non_max_suppression(self, clips: list[Clip]) -> list[Clip]:
        """Apply NMS across all selected clips to remove duplicates."""
        if not clips:
            return []
        
        # Sort by viral score
        clips = sorted(clips, key=lambda c: c.viral_score, reverse=True)
        
        kept = []
        for clip in clips:
            # Check against already kept clips
            overlap = False
            for kept_clip in kept:
                intersection = max(0, min(clip.end_time, kept_clip.end_time) - 
                                 max(clip.start_time, kept_clip.start_time))
                union = max(clip.end_time, kept_clip.end_time) - min(clip.start_time, kept_clip.start_time)
                iou = intersection / union if union > 0 else 0
                
                if iou > self.config.nms_iou_threshold:
                    overlap = True
                    break
            
            if not overlap:
                kept.append(clip)
        
        return kept


async def run_clip_selection(job: PipelineJob) -> PipelineJob:
    """Entry point for clip selection stage."""
    stage = ClipSelectionStage(job)
    return await stage.run()