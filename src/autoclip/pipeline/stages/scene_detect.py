"""
AutoClip Pipeline - Stage 2: Scene Detection & Scoring
Detect scenes, extract features, and score for viral potential.
"""
from __future__ import annotations

import asyncio
import cv2
import logging
import numpy as np
from pathlib import Path
from typing import Any, Optional

from autoclip.config import get_settings
from autoclip.models import JobStatus, PipelineJob, Scene

logger = logging.getLogger(__name__)


class SceneDetectionStage:
    """Stage 2: Detect scenes and score each for viral potential."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        self.config = self.settings.pipeline.scene_detection
    
    async def run(self) -> PipelineJob:
        """Execute scene detection and scoring."""
        self.job.status = JobStatus.SCENE_DETECTING
        self.job.current_stage = "scene_detection"
        self.job.progress_percent = 25.0
        
        if not self.job.video_metadata or not self.job.video_metadata.file_path:
            raise ValueError("No video metadata or file path available")
        
        video_path = self.job.video_metadata.file_path
        
        try:
            # Detect scene boundaries
            scenes = await self._detect_scenes(video_path)
            
            # Extract features and score each scene
            for i, scene in enumerate(scenes):
                self.job.progress_percent = 25.0 + (i / len(scenes)) * 15.0
                await self._score_scene(scene, video_path)
            
            # Filter by minimum viral score
            self.job.scenes = [
                s for s in scenes 
                if s.viral_score >= self.config.min_viral_score
            ]
            
            self.job.status = JobStatus.SCENES_DETECTED
            self.job.progress_percent = 40.0
            logger.info(f"Detected {len(scenes)} scenes, {len(self.job.scenes)} above threshold")
            
        except Exception as e:
            self.job.status = JobStatus.FAILED
            self.job.error_message = f"Scene detection failed: {str(e)}"
            logger.error(f"Scene detection failed for job {self.job.id}: {e}")
            raise
        
        return self.job
    
    async def _detect_scenes(self, video_path: Path) -> list[Scene]:
        """Detect scene boundaries using OpenCV/scenedetect."""
        # Use ffmpeg scene detection (fast, no ML dependencies)
        cmd = [
            "ffprobe", "-v", "quiet",
            "-show_frames", "-select_streams", "v:0",
            "-of", "csv=p=0",
            "-read_intervals", "%+#1",  # Read all frames
            str(video_path)
        ]
        
        # Actually use a simpler approach: sample frames and detect changes
        scenes = await self._detect_scenes_ffmpeg(video_path)
        
        # If too few scenes, also try content-based detection
        if len(scenes) < 3:
            scenes = await self._detect_scenes_content(video_path)
        
        return scenes
    
    async def _detect_scenes_ffmpeg(self, video_path: Path) -> list[Scene]:
        """Use ffmpeg scene detection filter."""
        # Create temp file for scene timestamps
        import tempfile
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            temp_file = f.name
        
        try:
            # Use ffmpeg's select filter with scene detection
            threshold = self.config.threshold / 100.0  # Convert to 0-1
            cmd = [
                "ffmpeg", "-i", str(video_path),
                "-filter:v", f"select='gt(scene,{threshold})',showinfo",
                "-f", "null", "-",
            ]
            
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await proc.communicate()
            
            # Parse scene timestamps from stderr
            scenes = self._parse_scene_timestamps(stderr.decode(), video_path)
            return scenes
            
        finally:
            Path(temp_file).unlink(missing_ok=True)
    
    def _parse_scene_timestamps(self, ffmpeg_output: str, video_path: Path) -> list[Scene]:
        """Parse scene timestamps from ffmpeg output."""
        import re
        
        # Get video duration
        duration = self.job.video_metadata.duration_seconds
        
        # Find scene timestamps in ffmpeg output
        # Format: pts_time:12.34
        timestamps = [0.0]
        for line in ffmpeg_output.split("\n"):
            match = re.search(r"pts_time:(\d+\.?\d*)", line)
            if match:
                timestamps.append(float(match.group(1)))
        
        timestamps.append(duration)
        timestamps = sorted(set(timestamps))
        
        # Create scenes from timestamps
        scenes = []
        for i in range(len(timestamps) - 1):
            start = timestamps[i]
            end = timestamps[i + 1]
            dur = end - start
            
            if dur >= self.config.min_scene_duration and dur <= self.config.max_scene_duration:
                scene = Scene(
                    video_id=self.job.video_metadata.id,
                    start_time=start,
                    end_time=end,
                )
                scenes.append(scene)
        
        return scenes
    
    async def _detect_scenes_content(self, video_path: Path) -> list[Scene]:
        """Content-based scene detection using OpenCV (fallback)."""
        cap = cv2.VideoCapture(str(video_path))
        if not cap.isOpened():
            return []
        
        fps = cap.get(cv2.CAP_PROP_FPS)
        total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))
        duration = total_frames / fps if fps > 0 else self.job.video_metadata.duration_seconds
        
        # Sample frames
        sample_rate = max(1, int(fps))  # 1 frame per second
        prev_hist = None
        scene_starts = [0.0]
        frame_idx = 0
        
        while True:
            ret, frame = cap.read()
            if not ret:
                break
            
            if frame_idx % sample_rate == 0:
                # Convert to HSV and compute histogram
                hsv = cv2.cvtColor(frame, cv2.COLOR_BGR2HSV)
                hist = cv2.calcHist([hsv], [0, 1], None, [50, 60], [0, 180, 0, 256])
                cv2.normalize(hist, hist)
                
                if prev_hist is not None:
                    # Compare histograms
                    diff = cv2.compareHist(prev_hist, hist, cv2.HISTCMP_CORREL)
                    if diff < 0.8:  # Scene change threshold
                        timestamp = frame_idx / fps
                        if timestamp - scene_starts[-1] >= self.config.min_scene_duration:
                            scene_starts.append(timestamp)
                
                prev_hist = hist
            
            frame_idx += 1
        
        cap.release()
        
        # Create scenes
        scene_starts.append(duration)
        scenes = []
        for i in range(len(scene_starts) - 1):
            start = scene_starts[i]
            end = scene_starts[i + 1]
            dur = end - start
            
            if dur >= self.config.min_scene_duration and dur <= self.config.max_scene_duration:
                scene = Scene(
                    video_id=self.job.video_metadata.id,
                    start_time=start,
                    end_time=end,
                )
                scenes.append(scene)
        
        return scenes
    
    async def _score_scene(self, scene: Scene, video_path: Path) -> None:
        """Score a scene for viral potential."""
        weights = self.config.scoring_weights
        
        # Visual score
        scene.visual_score = await self._score_visual(scene, video_path)
        
        # Audio score
        scene.audio_score = await self._score_audio(scene, video_path)
        
        # Text score (OCR)
        scene.text_score = await self._score_text(scene, video_path)
        
        # Engagement prediction
        scene.engagement_score = await self._predict_engagement(scene)
        
        # Combined viral score
        scene.viral_score = (
            weights["visual"] * scene.visual_score +
            weights["audio"] * scene.audio_score +
            weights["text"] * scene.text_score +
            weights["engagement"] * scene.engagement_score
        )
    
    async def _score_visual(self, scene: Scene, video_path: Path) -> float:
        """Score visual interestingness: faces, motion, color variety."""
        score = 0.0
        
        # Extract middle frame for analysis
        middle_time = (scene.start_time + scene.end_time) / 2
        
        try:
            # Use ffmpeg to extract frame
            import tempfile
            with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as f:
                temp_frame = f.name
            
            cmd = [
                "ffmpeg", "-ss", str(middle_time), "-i", str(video_path),
                "-vframes", "1", "-q:v", "2", temp_frame, "-y"
            ]
            proc = await asyncio.create_subprocess_exec(*cmd)
            await proc.communicate()
            
            # Analyze frame
            frame = cv2.imread(temp_frame)
            if frame is not None:
                # Face detection
                face_cascade = cv2.CascadeClassifier(
                    cv2.data.haarcascades + "haarcascade_frontalface_default.xml"
                )
                gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
                faces = face_cascade.detectMultiScale(gray, 1.1, 4)
                scene.face_detected = len(faces) > 0
                scene.face_tracks = [{"bbox": list(f), "confidence": 1.0} for f in faces]
                
                # Score: faces present = higher score
                if scene.face_detected:
                    score += 0.4
                
                # Color variety (dominant colors)
                pixels = frame.reshape(-1, 3)
                kmeans = cv2.kmeans(
                    np.float32(pixels), 5, None,
                    (cv2.TERM_CRITERIA_EPS + cv2.TERM_CRITERIA_MAX_ITER, 10, 1.0),
                    10, cv2.KMEANS_RANDOM_CENTERS
                )[2]
                scene.dominant_colors = [
                    f"#{int(c[2]):02x}{int(c[1]):02x}{int(c[0]):02x}" 
                    for c in kmeans
                ]
                
                # Motion intensity (sample a few frames)
                scene.motion_intensity = await self._compute_motion(video_path, scene)
                score += min(scene.motion_intensity * 0.3, 0.3)
            
            Path(temp_frame).unlink(missing_ok=True)
            
        except Exception as e:
            logger.warning(f"Visual scoring error: {e}")
        
        return min(score, 1.0)
    
    async def _compute_motion(self, video_path: Path, scene: Scene) -> float:
        """Compute average motion intensity in scene."""
        # Sample 3 frames
        times = [
            scene.start_time + (scene.end_time - scene.start_time) * i / 4
            for i in range(1, 4)
        ]
        
        motions = []
        for t in times:
            with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as f:
                temp_frame = f.name
            
            try:
                cmd = ["ffmpeg", "-ss", str(t), "-i", str(video_path), "-vframes", "1", temp_frame, "-y"]
                proc = await asyncio.create_subprocess_exec(*cmd)
                await proc.communicate()
                
                frame = cv2.imread(temp_frame)
                if frame is not None:
                    gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
                    # Use Laplacian variance as motion proxy
                    motions.append(cv2.Laplacian(gray, cv2.CV_64F).var())
                
                Path(temp_frame).unlink(missing_ok=True)
            except Exception:
                pass
        
        if motions:
            return min(np.mean(motions) / 1000.0, 1.0)
        return 0.0
    
    async def _score_audio(self, scene: Scene, video_path: Path) -> float:
        """Score audio: speech presence, energy, music."""
        score = 0.0
        
        try:
            # Extract audio segment
            import tempfile
            with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as f:
                temp_audio = f.name
            
            cmd = [
                "ffmpeg", "-ss", str(scene.start_time), "-t", str(scene.duration),
                "-i", str(video_path), "-vn", "-acodec", "pcm_s16le", "-ar", "16000", "-ac", "1",
                temp_audio, "-y"
            ]
            proc = await asyncio.create_subprocess_exec(*cmd)
            await proc.communicate()
            
            # Analyze audio
            import soundfile as sf
            data, sr = sf.read(temp_audio)
            
            if len(data) > 0:
                # RMS energy
                rms = np.sqrt(np.mean(data**2))
                scene.avg_volume = float(rms)
                
                # Simple speech detection: energy in speech bands
                # High energy + variation = likely speech
                energy_var = np.var(np.abs(data))
                if rms > 0.01 and energy_var > 0.0001:
                    scene.speech_detected = True
                    score += 0.5
                
                # Music detection: sustained tones, harmonic content
                # Simplified: check for periodicity
                if len(data) > sr:
                    autocorr = np.correlate(data[:sr], data[:sr], mode="full")
                    peaks = np.where(autocorr > 0.5 * np.max(autocorr))[0]
                    if len(peaks) > 5:
                        scene.music_detected = True
                        score += 0.3
                
                # Silence ratio
                silence_thresh = 0.005
                silent_samples = np.sum(np.abs(data) < silence_thresh)
                scene.silence_ratio = silent_samples / len(data)
                if scene.silence_ratio < 0.3:
                    score += 0.2
            
            Path(temp_audio).unlink(missing_ok=True)
            
        except Exception as e:
            logger.warning(f"Audio scoring error: {e}")
        
        return min(score, 1.0)
    
    async def _score_text(self, scene: Scene, video_path: Path) -> float:
        """Score text presence via OCR (simplified)."""
        # For now, return a small base score
        # In production, would use Tesseract or EasyOCR on sampled frames
        return 0.1
    
    async def _predict_engagement(self, scene: Scene) -> float:
        """Predict engagement based on video metadata and scene features."""
        # Simple heuristic based on scene duration and features
        score = 0.0
        
        # Optimal duration for shorts: 15-60 seconds
        if 15 <= scene.duration <= 60:
            score += 0.4
        elif 60 < scene.duration <= 90:
            score += 0.2
        
        # Face presence boosts engagement
        if scene.face_detected:
            score += 0.3
        
        # Speech presence
        if scene.speech_detected:
            score += 0.2
        
        # High motion
        if scene.motion_intensity > 0.5:
            score += 0.1
        
        return min(score, 1.0)


async def run_scene_detection(job: PipelineJob) -> PipelineJob:
    """Entry point for scene detection stage."""
    stage = SceneDetectionStage(job)
    return await stage.run()