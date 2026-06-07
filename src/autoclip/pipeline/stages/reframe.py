"""
AutoClip Pipeline - Stage 3: Smart Reframe
Convert 16:9 landscape to 9:16 vertical with intelligent subject tracking.
"""
from __future__ import annotations

import asyncio
import cv2
import logging
import numpy as np
from pathlib import Path
from typing import Any, Optional

from autoclip.config import get_settings
from autoclip.models import Clip, JobStatus, PipelineJob

logger = logging.getLogger(__name__)


class SmartReframeStage:
    """Stage 3: Smart reframe 16:9 → 9:16 with subject tracking."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        self.config = self.settings.pipeline.smart_reframe
        self.face_cascade = cv2.CascadeClassifier(
            cv2.data.haarcascades + "haarcascade_frontalface_default.xml"
        )
        # Try to load YOLO for person detection (optional)
        self.yolo_net = None
        self._init_yolo()
    
    def _init_yolo(self) -> None:
        """Initialize YOLO for person detection if available."""
        try:
            # Check for YOLO weights
            weights_path = Path("models/yolov8n.onnx")
            if weights_path.exists():
                self.yolo_net = cv2.dnn.readNetFromONNX(str(weights_path))
                logger.info("YOLO model loaded for person detection")
        except Exception as e:
            logger.warning(f"YOLO not available, using face detection only: {e}")
    
    async def run(self) -> PipelineJob:
        """Execute smart reframe for all selected clips."""
        self.job.status = JobStatus.REFRAMING
        self.job.current_stage = "smart_reframe"
        self.job.progress_percent = 45.0
        
        if not self.config.enabled:
            logger.info("Smart reframe disabled, using center crop")
            await self._center_crop_all()
            self.job.status = JobStatus.REFRAMED
            self.job.progress_percent = 55.0
            return self.job
        
        if not self.job.clips:
            logger.warning("No clips to reframe")
            self.job.status = JobStatus.REFRAMED
            return self.job
        
        for i, clip in enumerate(self.job.clips):
            self.job.progress_percent = 45.0 + (i / len(self.job.clips)) * 10.0
            await self._reframe_clip(clip)
        
        self.job.status = JobStatus.REFRAMED
        self.job.progress_percent = 55.0
        logger.info(f"Reframed {len(self.job.clips)} clips")
        return self.job
    
    async def _center_crop_all(self) -> None:
        """Simple center crop fallback for all clips."""
        for clip in self.job.clips:
            clip.reframe_data = {"mode": "center_crop"}
            clip.reframe_mode = "center"
    
    async def _reframe_clip(self, clip: Clip) -> None:
        """Reframe a single clip with subject tracking."""
        if not self.job.video_metadata or not self.job.video_metadata.file_path:
            clip.reframe_data = {"mode": "center_crop", "error": "No source video"}
            return
        
        video_path = self.job.video_metadata.file_path
        src_w = self.job.video_metadata.width
        src_h = self.job.video_metadata.height
        
        if src_w <= 0 or src_h <= 0:
            clip.reframe_data = {"mode": "center_crop", "error": "Invalid source dimensions"}
            return
        
        # Target 9:16 dimensions
        target_w = clip.output_width
        target_h = clip.output_height
        
        # Calculate crop region per frame
        crop_data = await self._track_subject(
            video_path, clip.start_time, clip.end_time, src_w, src_h, target_w, target_h
        )
        
        clip.reframe_data = crop_data
        clip.reframe_mode = self.config.tracker
    
    async def _track_subject(
        self, video_path: Path, start: float, end: float,
        src_w: int, src_h: int, target_w: int, target_h: int
    ) -> dict:
        """Track subject and compute crop coordinates for each frame."""
        duration = end - start
        fps = self.job.video_metadata.fps if self.job.video_metadata.fps > 0 else 30
        num_frames = int(duration * fps)
        
        # Target crop size (9:16 aspect from source)
        # We crop a 9:16 region from the 16:9 source
        crop_h = src_h
        crop_w = int(src_h * 9 / 16)
        
        if crop_w > src_w:
            # Source is taller than 16:9, crop height instead
            crop_w = src_w
            crop_h = int(src_w * 16 / 9)
        
        # Detect subjects in key frames
        key_frame_times = [
            start + duration * i / max(1, num_frames // 30)
            for i in range(min(30, num_frames))
        ]
        
        subject_positions = []
        for t in key_frame_times:
            pos = await self._detect_subject_at_time(video_path, t, src_w, src_h)
            if pos:
                subject_positions.append((t, pos))
        
        # Smooth positions with Kalman filter
        smoothed = self._smooth_positions(subject_positions, duration, fps)
        
        # Generate crop coordinates for each frame
        crops = []
        for i in range(num_frames):
            t = start + i / fps
            # Interpolate position
            x, y = self._interpolate_position(smoothed, t)
            
            # Ensure crop stays within bounds
            x = max(0, min(src_w - crop_w, x))
            y = max(0, min(src_h - crop_h, y))
            
            crops.append({
                "frame": i,
                "time": t,
                "x": int(x),
                "y": int(y),
                "w": crop_w,
                "h": crop_h,
            })
        
        return {
            "mode": self.config.tracker,
            "source_width": src_w,
            "source_height": src_h,
            "crop_width": crop_w,
            "crop_height": crop_h,
            "target_width": target_w,
            "target_height": target_h,
            "crops": crops,
            "fallback_mode": self.config.fallback_mode,
        }
    
    async def _detect_subject_at_time(
        self, video_path: Path, time: float, src_w: int, src_h: int
    ) -> Optional[tuple]:
        """Detect primary subject (face/person) at a specific time."""
        # Extract frame
        import tempfile
        with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as f:
            temp_frame = f.name
        
        try:
            cmd = [
                "ffmpeg", "-ss", str(time), "-i", str(video_path),
                "-vframes", "1", "-q:v", "2", temp_frame, "-y"
            ]
            proc = await asyncio.create_subprocess_exec(*cmd)
            await proc.communicate()
            
            frame = cv2.imread(temp_frame)
            if frame is None:
                return None
            
            # Try YOLO first (person detection)
            if self.yolo_net is not None:
                pos = self._detect_person_yolo(frame)
                if pos:
                    return pos
            
            # Fallback to face detection
            pos = self._detect_face(frame)
            if pos:
                return pos
            
            # Fallback: center of frame
            return (src_w // 2, src_h // 2)
            
        finally:
            Path(temp_frame).unlink(missing_ok=True)
    
    def _detect_person_yolo(self, frame: np.ndarray) -> Optional[tuple]:
        """Detect person using YOLO."""
        try:
            blob = cv2.dnn.blobFromImage(frame, 1/255.0, (640, 640), swapRB=True, crop=False)
            self.yolo_net.setInput(blob)
            outputs = self.yolo_net.forward()
            
            # Parse YOLO output (simplified for YOLOv8)
            h, w = frame.shape[:2]
            best_conf = 0
            best_box = None
            
            for output in outputs:
                for detection in output:
                    scores = detection[5:]
                    class_id = np.argmax(scores)
                    confidence = scores[class_id]
                    
                    # Class 0 = person in COCO
                    if class_id == 0 and confidence > 0.5:
                        if confidence > best_conf:
                            best_conf = confidence
                            cx, cy, bw, bh = detection[:4]
                            x = int((cx - bw/2) * w)
                            y = int((cy - bh/2) * h)
                            best_box = (x + bw*w/2, y + bh*h/2)
            
            return best_box
        except Exception:
            return None
    
    def _detect_face(self, frame: np.ndarray) -> Optional[tuple]:
        """Detect largest face using Haar cascade."""
        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        faces = self.face_cascade.detectMultiScale(gray, 1.1, 4)
        
        if len(faces) > 0:
            # Return center of largest face
            largest = max(faces, key=lambda f: f[2] * f[3])
            x, y, w, h = largest
            return (x + w//2, y + h//2)
        
        return None
    
    def _smooth_positions(
        self, positions: list[tuple], duration: float, fps: float
    ) -> list[tuple]:
        """Smooth subject positions using exponential moving average."""
        if not positions:
            return [(duration/2, (self.job.video_metadata.width//2, self.job.video_metadata.height//2))]
        
        # Simple EMA smoothing
        smoothed = []
        alpha = self.config.smooth_factor
        
        prev_x, prev_y = positions[0][1]
        for t, (x, y) in positions:
            smooth_x = alpha * x + (1 - alpha) * prev_x
            smooth_y = alpha * y + (1 - alpha) * prev_y
            smoothed.append((t, (smooth_x, smooth_y)))
            prev_x, prev_y = smooth_x, smooth_y
        
        return smoothed
    
    def _interpolate_position(self, smoothed: list[tuple], target_time: float) -> tuple:
        """Interpolate position at target time."""
        if not smoothed:
            src_w = self.job.video_metadata.width
            src_h = self.job.video_metadata.height
            return (src_w // 2, src_h // 2)
        
        if len(smoothed) == 1:
            return smoothed[0][1]
        
        # Find surrounding keyframes
        for i in range(len(smoothed) - 1):
            t1, pos1 = smoothed[i]
            t2, pos2 = smoothed[i + 1]
            if t1 <= target_time <= t2:
                # Linear interpolation
                ratio = (target_time - t1) / (t2 - t1) if t2 != t1 else 0
                x = pos1[0] + ratio * (pos2[0] - pos1[0])
                y = pos1[1] + ratio * (pos2[1] - pos1[1])
                return (x, y)
        
        # Before first or after last
        if target_time < smoothed[0][0]:
            return smoothed[0][1]
        return smoothed[-1][1]


async def run_smart_reframe(job: PipelineJob) -> PipelineJob:
    """Entry point for smart reframe stage."""
    stage = SmartReframeStage(job)
    return await stage.run()