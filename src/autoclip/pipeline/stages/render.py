"""
AutoClip Pipeline - Stage 6: Video Rendering
Render final vertical videos with captions, branding, and platform formatting.
"""
from __future__ import annotations

import asyncio
import logging
import tempfile
from pathlib import Path
from typing import Any, Optional

from autoclip.config import get_settings
from autoclip.models import Clip, JobStatus, PipelineJob, Platform

logger = logging.getLogger(__name__)


class RenderStage:
    """Stage 6: Render final vertical videos with all effects."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        self.branding = self.settings.branding
    
    async def run(self) -> PipelineJob:
        """Execute video rendering for all clips."""
        self.job.status = JobStatus.UPLOADING  # Reusing status for rendering
        self.job.current_stage = "rendering"
        self.job.progress_percent = 75.0
        
        if not self.job.clips:
            logger.warning("No clips to render")
            self.job.progress_percent = 85.0
            return self.job
        
        for i, clip in enumerate(self.job.clips):
            self.job.progress_percent = 75.0 + (i / len(self.job.clips)) * 10.0
            await self._render_clip(clip)
        
        self.job.progress_percent = 85.0
        logger.info(f"Rendered {len(self.job.clips)} clips")
        return self.job
    
    async def _render_clip(self, clip: Clip) -> None:
        """Render a single clip to final vertical video."""
        if not self.job.video_metadata or not self.job.video_metadata.file_path:
            logger.error(f"No source video for clip {clip.id}")
            return
        
        video_path = self.job.video_metadata.file_path
        output_dir = self.settings.storage.output_dir
        output_dir.mkdir(parents=True, exist_ok=True)
        
        output_path = output_dir / f"{clip.id}_{clip.platform.value}.mp4"
        
        try:
            # Build FFmpeg filter complex
            filter_complex = self._build_filter_complex(clip)
            
            # Build FFmpeg command
            cmd = self._build_ffmpeg_cmd(video_path, output_path, filter_complex, clip)
            
            # Execute
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await proc.communicate()
            
            if proc.returncode != 0:
                raise RuntimeError(f"FFmpeg failed: {stderr.decode()}")
            
            # Verify output
            if output_path.exists() and output_path.stat().st_size > 0:
                clip.output_path = output_path
                clip.file_size_bytes = output_path.stat().st_size
                logger.info(f"Rendered clip {clip.id} -> {output_path}")
            else:
                raise RuntimeError("Output file not created")
                
        except Exception as e:
            logger.error(f"Render failed for clip {clip.id}: {e}")
            clip.output_path = None
    
    def _build_filter_complex(self, clip: Clip) -> str:
        """Build FFmpeg filter complex for reframe + captions + branding."""
        filters = []
        
        # 1. Smart reframe crop
        if clip.reframe_data and clip.reframe_data.get("crops"):
            crop_filter = self._build_crop_filter(clip.reframe_data)
            filters.append(crop_filter)
        else:
            # Center crop fallback
            src_w = self.job.video_metadata.width
            src_h = self.job.video_metadata.height
            crop_w = int(src_h * 9 / 16)
            crop_x = (src_w - crop_w) // 2
            filters.append(f"crop={crop_w}:{src_h}:{crop_x}:0")
        
        # 2. Scale to target resolution
        filters.append(f"scale={clip.output_width}:{clip.output_height}:flags=lanczos")
        
        # 3. Add captions
        if clip.caption_segments:
            caption_filter = self._build_caption_filter(clip)
            if caption_filter:
                filters.append(caption_filter)
        
        # 4. Add watermark/branding
        if self.branding.get("watermark", {}).get("enabled", False):
            watermark_filter = self._build_watermark_filter(clip)
            if watermark_filter:
                filters.append(watermark_filter)
        
        # Join filters with commas
        return ",".join(filters)
    
    def _build_crop_filter(self, reframe_data: dict) -> str:
        """Build dynamic crop filter from reframe data."""
        crops = reframe_data.get("crops", [])
        if not crops:
            return "crop=iw:ih:0:0"
        
        # Use sendcmd to dynamically change crop per frame
        # This is complex - simplified version uses a single average crop
        # For full dynamic crop, we'd use a more advanced approach
        
        # Calculate average crop position
        avg_x = sum(c["x"] for c in crops) / len(crops)
        avg_y = sum(c["y"] for c in crops) / len(crops)
        crop_w = crops[0]["w"]
        crop_h = crops[0]["h"]
        
        return f"crop={crop_w}:{crop_h}:{int(avg_x)}:{int(avg_y)}"
    
    def _build_caption_filter(self, clip: Clip) -> Optional[str]:
        """Build drawtext filter for captions."""
        if not clip.caption_segments:
            return None
        
        style = self.settings.get_caption_style(clip.platform.value)
        
        font_size = int(clip.output_height * style.get("font_size_ratio", 0.045))
        font_color = style.get("font_color", "white")
        outline_color = style.get("outline_color", "black")
        outline_width = style.get("outline_width", 3)
        
        # Position
        pos = style.get("position", "bottom_center")
        if pos == "bottom_center":
            y_expr = f"h - {int(clip.output_height * 0.15)} - text_h"
        elif pos == "top_center":
            y_expr = f"{int(clip.output_height * 0.1)}"
        else:
            y_expr = f"(h - text_h) / 2"
        
        x_expr = "(w - text_w) / 2"
        
        # Build drawtext for each segment
        # For simplicity, we'll use a single drawtext with enable expressions
        # In production, might want separate drawtext per segment
        
        drawtext_parts = []
        for i, seg in enumerate(clip.caption_segments):
            text = seg["text"].replace("'", "\\'").replace(":", "\\:")
            drawtext_parts.append(
                f"drawtext="
                f"text='{text}':"
                f"fontsize={font_size}:"
                f"fontcolor={font_color}:"
                f"bordercolor={outline_color}:"
                f"borderw={outline_width}:"
                f"x={x_expr}:"
                f"y={y_expr}:"
                f"enable='between(t,{seg['start']},{seg['end']})'"
            )
        
        return ",".join(drawtext_parts)
    
    def _build_watermark_filter(self, clip: Clip) -> Optional[str]:
        """Build watermark overlay filter."""
        wm_config = self.branding.get("watermark", {})
        wm_path = wm_config.get("image_path")
        
        if not wm_path or not Path(wm_path).exists():
            return None
        
        pos = wm_config.get("position", "bottom_right")
        opacity = wm_config.get("opacity", 0.8)
        scale = wm_config.get("scale", 0.15)
        
        # Position expressions
        if pos == "bottom_right":
            x_expr = f"W - overlay_w - {int(clip.output_width * 0.02)}"
            y_expr = f"H - overlay_h - {int(clip.output_height * 0.02)}"
        elif pos == "bottom_left":
            x_expr = f"{int(clip.output_width * 0.02)}"
            y_expr = f"H - overlay_h - {int(clip.output_height * 0.02)}"
        elif pos == "top_right":
            x_expr = f"W - overlay_w - {int(clip.output_width * 0.02)}"
            y_expr = f"{int(clip.output_height * 0.02)}"
        else:
            x_expr = f"(W - overlay_w) / 2"
            y_expr = f"(H - overlay_h) / 2"
        
        return (
            f"movie={wm_path}[wm];"
            f"[wm]scale={int(clip.output_width * scale)}:-1,format=rgba,colorchannelmixer=aa={opacity}[wm2];"
            f"[0:v][wm2]overlay={x_expr}:{y_expr}"
        )
    
    def _build_ffmpeg_cmd(
        self, input_path: Path, output_path: Path, filter_complex: str, clip: Clip
    ) -> list[str]:
        """Build complete FFmpeg command."""
        # Get platform-specific encoding settings
        platform_config = self.settings.get_platform_config(clip.platform.value)
        encoding = platform_config.get("encoding", {})
        
        codec = encoding.get("video_codec", "libx264")
        preset = encoding.get("preset", "medium")
        crf = encoding.get("crf", 23)
        audio_codec = encoding.get("audio_codec", "aac")
        audio_bitrate = encoding.get("audio_bitrate", "128k")
        
        cmd = [
            "ffmpeg", "-y",  # Overwrite output
            "-i", str(input_path),
            "-filter_complex", filter_complex,
            "-c:v", codec,
            "-preset", preset,
            "-crf", str(crf),
            "-c:a", audio_codec,
            "-b:a", audio_bitrate,
            "-movflags", "+faststart",  # Optimize for streaming
            "-pix_fmt", "yuv420p",  # Compatibility
            str(output_path),
        ]
        
        # Add platform-specific metadata
        if clip.platform == Platform.YOUTUBE_SHORTS:
            cmd.extend(["-metadata", "comment=YouTube Shorts"])
        elif clip.platform == Platform.TIKTOK:
            cmd.extend(["-metadata", "comment=TikTok"])
        elif clip.platform == Platform.FACEBOOK_REELS:
            cmd.extend(["-metadata", "comment=Facebook Reels"])
        
        return cmd


async def run_rendering(job: PipelineJob) -> PipelineJob:
    """Entry point for video rendering stage."""
    stage = RenderStage(job)
    return await stage.run()