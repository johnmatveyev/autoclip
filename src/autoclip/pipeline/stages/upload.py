"""
AutoClip Pipeline - Stage 7: Multi-Platform Upload
Upload rendered clips to YouTube Shorts, TikTok, and Facebook Reels.
"""
from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from typing import Any, Optional

import aiohttp

from autoclip.config import get_settings
from autoclip.models import Clip, JobStatus, PipelineJob, Platform, UploadResult

logger = logging.getLogger(__name__)


class UploadStage:
    """Stage 7: Upload clips to social media platforms."""
    
    def __init__(self, job: PipelineJob):
        self.job = job
        self.settings = get_settings()
        self.config = self.settings.pipeline.upload
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def run(self) -> PipelineJob:
        """Execute upload for all clips to all platforms."""
        self.job.status = JobStatus.UPLOADING
        self.job.current_stage = "uploading"
        self.job.progress_percent = 85.0
        
        if not self.job.clips:
            logger.warning("No clips to upload")
            self.job.status = JobStatus.COMPLETED
            self.job.progress_percent = 100.0
            return self.job
        
        # Filter clips with valid output files
        valid_clips = [c for c in self.job.clips if c.output_path and c.output_path.exists()]
        
        if not valid_clips:
            logger.error("No valid rendered clips to upload")
            self.job.status = JobStatus.FAILED
            self.job.error_message = "No valid rendered clips"
            return self.job
        
        # Upload each clip to each platform
        platforms = [Platform.YOUTUBE_SHORTS, Platform.TIKTOK, Platform.FACEBOOK_REELS]
        semaphore = asyncio.Semaphore(self.config.max_concurrent_uploads)
        
        async def upload_with_semaphore(clip: Clip, platform: Platform):
            async with semaphore:
                return await self._upload_clip(clip, platform)
        
        # Create upload tasks
        tasks = []
        for clip in valid_clips:
            for platform in platforms:
                # Skip if already uploaded to this platform
                if platform.value in clip.upload_status:
                    continue
                tasks.append(upload_with_semaphore(clip, platform))
        
        # Execute uploads
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Process results
        for result in results:
            if isinstance(result, Exception):
                logger.error(f"Upload task failed: {result}")
            elif isinstance(result, UploadResult):
                self._process_upload_result(result)
        
        self.job.status = JobStatus.COMPLETED
        self.job.progress_percent = 100.0
        logger.info("Upload stage completed")
        return self.job
    
    def _process_upload_result(self, result: UploadResult) -> None:
        """Update clip with upload result."""
        for clip in self.job.clips:
            if clip.id == result.clip_id:
                clip.upload_status[result.platform.value] = "success" if result.success else "failed"
                if result.post_id:
                    clip.upload_ids[result.platform.value] = result.post_id
                if result.url:
                    clip.upload_urls[result.platform.value] = result.url
                if not result.success:
                    clip.upload_status[result.platform.value] = f"failed: {result.error}"
                break
    
    async def _upload_clip(self, clip: Clip, platform: Platform) -> UploadResult:
        """Upload a single clip to a platform."""
        if not clip.output_path or not clip.output_path.exists():
            return UploadResult(
                success=False, platform=platform, clip_id=clip.id,
                error="Output file not found"
            )
        
        try:
            if platform == Platform.YOUTUBE_SHORTS:
                return await self._upload_youtube(clip)
            elif platform == Platform.TIKTOK:
                return await self._upload_tiktok(clip)
            elif platform == Platform.FACEBOOK_REELS:
                return await self._upload_facebook(clip)
            else:
                return UploadResult(
                    success=False, platform=platform, clip_id=clip.id,
                    error=f"Unknown platform: {platform}"
                )
        except Exception as e:
            logger.error(f"Upload to {platform.value} failed for clip {clip.id}: {e}")
            return UploadResult(
                success=False, platform=platform, clip_id=clip.id,
                error=str(e)
            )
    
    async def _upload_youtube(self, clip: Clip) -> UploadResult:
        """Upload to YouTube Shorts via YouTube Data API v3."""
        # This requires OAuth2 token - simplified implementation
        # In production, use google-auth and google-api-python-client
        
        platform_config = self.settings.get_platform_config("youtube")
        access_token = os.getenv("AUTOCLIP_YOUTUBE_ACCESS_TOKEN")
        
        if not access_token:
            return UploadResult(
                success=False, platform=Platform.YOUTUBE_SHORTS, clip_id=clip.id,
                error="YouTube access token not configured (set AUTOCLIP_YOUTUBE_ACCESS_TOKEN)"
            )
        
        # Step 1: Initialize resumable upload
        upload_url = await self._youtube_init_upload(access_token, clip)
        if not upload_url:
            return UploadResult(
                success=False, platform=Platform.YOUTUBE_SHORTS, clip_id=clip.id,
                error="Failed to initialize YouTube upload"
            )
        
        # Step 2: Upload video file
        video_id = await self._youtube_upload_file(access_token, upload_url, clip)
        if not video_id:
            return UploadResult(
                success=False, platform=Platform.YOUTUBE_SHORTS, clip_id=clip.id,
                error="Failed to upload video to YouTube"
            )
        
        # Step 3: Set metadata (title, description, tags, Shorts category)
        await self._youtube_set_metadata(access_token, video_id, clip)
        
        return UploadResult(
            success=True,
            platform=Platform.YOUTUBE_SHORTS,
            clip_id=clip.id,
            post_id=video_id,
            url=f"https://youtube.com/shorts/{video_id}",
        )
    
    async def _youtube_init_upload(self, access_token: str, clip: Clip) -> Optional[str]:
        """Initialize YouTube resumable upload."""
        url = "https://www.googleapis.com/upload/youtube/v3/videos"
        params = {
            "part": "snippet,status",
            "uploadType": "resumable",
        }
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
            "X-Upload-Content-Type": "video/mp4",
        }
        body = {
            "snippet": {
                "title": clip.caption_segments[0]["text"][:100] if clip.caption_segments else "Short",
                "description": f"AutoClip generated\n\n#shorts #viral #clips",
                "tags": self.config.youtube.tags,
                "categoryId": self.config.youtube.category_id,
            },
            "status": {
                "privacyStatus": self.config.youtube.privacy_status,
                "selfDeclaredMadeForKids": False,
            },
        }
        
        if not self.session:
            return None
        
        async with self.session.post(url, params=params, headers=headers, json=body) as resp:
            if resp.status == 200:
                return resp.headers.get("Location")
            logger.error(f"YouTube init upload failed: {resp.status} {await resp.text()}")
            return None
    
    async def _youtube_upload_file(self, access_token: str, upload_url: str, clip: Clip) -> Optional[str]:
        """Upload video file to YouTube."""
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "video/mp4",
        }
        
        if not self.session:
            return None
        
        with open(clip.output_path, "rb") as f:
            async with self.session.put(upload_url, headers=headers, data=f) as resp:
                if resp.status in (200, 201):
                    data = await resp.json()
                    return data.get("id")
                logger.error(f"YouTube file upload failed: {resp.status} {await resp.text()}")
                return None
    
    async def _youtube_set_metadata(self, access_token: str, video_id: str, clip: Clip) -> bool:
        """Update video metadata after upload."""
        url = f"https://www.googleapis.com/youtube/v3/videos"
        params = {"part": "snippet,status"}
        headers = {"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"}
        body = {
            "id": video_id,
            "snippet": {
                "title": clip.caption_segments[0]["text"][:100] if clip.caption_segments else "Short",
                "categoryId": self.config.youtube.category_id,
            },
            "status": {"privacyStatus": self.config.youtube.privacy_status},
        }
        
        if not self.session:
            return False
        
        async with self.session.put(url, params=params, headers=headers, json=body) as resp:
            return resp.status == 200
    
    async def _upload_tiktok(self, clip: Clip) -> UploadResult:
        """Upload to TikTok via TikTok API."""
        # TikTok API requires Business Account and specific permissions
        # Simplified - in production use tiktok-api or official SDK
        
        access_token = os.getenv("AUTOCLIP_TIKTOK_ACCESS_TOKEN")
        if not access_token:
            return UploadResult(
                success=False, platform=Platform.TIKTOK, clip_id=clip.id,
                error="TikTok access token not configured"
            )
        
        # TikTok uses a two-step process: create draft -> publish
        # This is a placeholder implementation
        logger.warning("TikTok upload not fully implemented - requires Business API approval")
        
        return UploadResult(
            success=False, platform=Platform.TIKTOK, clip_id=clip.id,
            error="TikTok upload requires Business API implementation"
        )
    
    async def _upload_facebook(self, clip: Clip) -> UploadResult:
        """Upload to Facebook Reels via Graph API."""
        # Facebook Graph API for Reels
        access_token = os.getenv("AUTOCLIP_FACEBOOK_ACCESS_TOKEN")
        page_id = self.config.facebook.page_id or os.getenv("AUTOCLIP_FACEBOOK_PAGE_ID")
        
        if not access_token or not page_id:
            return UploadResult(
                success=False, platform=Platform.FACEBOOK_REELS, clip_id=clip.id,
                error="Facebook access token or page ID not configured"
            )
        
        # Upload to Facebook Reels
        # This is a placeholder - requires Page access token with video_upload permission
        logger.warning("Facebook Reels upload not fully implemented")
        
        return UploadResult(
            success=False, platform=Platform.FACEBOOK_REELS, clip_id=clip.id,
            error="Facebook Reels upload requires Graph API implementation"
        )


async def run_upload(job: PipelineJob) -> PipelineJob:
    """Entry point for upload stage."""
    async with UploadStage(job) as stage:
        return await stage.run()