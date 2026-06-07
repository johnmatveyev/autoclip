# AutoClip: YouTube Landscape → Vertical Shorts/Reels Implementation Plan

> **For Hermes:** Use subagent-driven-development skill to implement this plan task-by-task.

**Goal:** Build a fully automated pipeline that takes YouTube landscape (16:9) videos, extracts viral clips, converts to vertical (9:16), adds styled captions, and uploads to YouTube Shorts, TikTok, and Facebook Reels.

**Architecture:** Modular pipeline with 6 stages: (1) Ingest → (2) Scene Detection & Scoring → (3) Smart Reframe (16:9→9:16) → (4) Clip Selection → (5) Caption Generation & Burn-in → (6) Multi-platform Upload. Orchestrated via a queue/worker system with a web dashboard for monitoring.

**Tech Stack:**
- Video Processing: FFmpeg (via python-ffmpeg), OpenCV for scene detection
- AI/ML: Whisper (local) for transcription, CLIP/YOLO for visual scoring, custom engagement predictor
- Captioning: Whisper timestamps + custom styling engine (PIL/ImageMagick)
- Upload: YouTube Data API v3, TikTok API, Facebook Graph API
- Orchestration: Redis + RQ (or Celery) for queue, FastAPI for API/dashboard
- Frontend: React + Tailwind (beautiful dashboard)
- Deploy: Docker Compose, systemd/cron for scheduling

---

## Project Structure

```
autoclip/
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── config/
│   ├── settings.yaml
│   ├── platforms.yaml
│   └── styles/
│       ├── captions.yaml
│       └── branding.yaml
├── src/
│   ├── autoclip/
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── pipeline/
│   │   │   ├── __init__.py
│   │   │   ├── orchestrator.py
│   │   │   ├── stages/
│   │   │   │   ├── __init__.py
│   │   │   │   ├── ingest.py
│   │   │   │   ├── scene_detect.py
│   │   │   │   ├── smart_reframe.py
│   │   │   │   ├── clip_select.py
│   │   │   │   ├── caption.py
│   │   │   │   └── upload.py
│   │   │   └── models.py
│   │   ├── workers/
│   │   │   ├── __init__.py
│   │   │   ├── queue.py
│   │   │   ├── tasks.py
│   │   │   └── scheduler.py
│   │   ├── platforms/
│   │   │   ├── __init__.py
│   │   │   ├── base.py
│   │   │   ├── youtube.py
│   │   │   ├── tiktok.py
│   │   │   └── facebook.py
│   │   ├── video/
│   │   │   ├── __init__.py
│   │   │   ├── ffmpeg_wrapper.py
│   │   │   ├── scene_detect.py
│   │   │   ├── reframe.py
│   │   │   └── caption_burn.py
│   │   ├── ai/
│   │   │   ├── __init__.py
│   │   │   ├── whisper_wrapper.py
│   │   │   ├── clip_scorer.py
│   │   │   └── face_tracker.py
│   │   ├── api/
│   │   │   ├── __init__.py
│   │   │   ├── main.py
│   │   │   ├── routes/
│   │   │   │   ├── __init__.py
│   │   │   │   ├── jobs.py
│   │   │   │   ├── sources.py
│   │   │   │   ├── clips.py
│   │   │   │   └── analytics.py
│   │   │   └── schemas.py
│   │   ├── dashboard/
│   │   │   ├── static/
│   │   │   └── templates/
│   │   └── utils/
│   │       ├── __init__.py
│   │       ├── logging.py
│   │       ├── metrics.py
│   │       └── cleanup.py
├── frontend/
│   ├── package.json
│   └── src/
├── tests/
│   ├── unit/
│   ├── integration/
│   └── fixtures/
├── scripts/
│   ├── init_db.py
│   ├── process_channel.py
│   └── worker.py
└── docs/


---

## Stage 2: Scene Detection & Scoring (`src/autoclip/pipeline/stages/scene_detect.py`)

**Objective:** Detect scene boundaries, score each segment for viral potential (visual + audio + text).

### Task 2.1: Create Scene Detection Stage Skeleton
- **Files:** Create `src/autoclip/pipeline/stages/scene_detect.py`
- **Code:** Basic class with `run(video_path: Path) -> SceneDetectionResult`

### Task 2.2: Implement OpenCV Scene Detection
- **Files:** Modify `src/autoclip/video/scene_detect.py`
- **Dependencies:** `opencv-python`, `scenedetect` in pyproject.toml
- **Algorithm:** Content-aware detection (histogram diff + adaptive threshold)
- **Output:** List of (start_time, end_time, confidence) tuples

### Task 2.3: Implement Multi-Modal Clip Scoring
- **Files:** Create `src/autoclip/ai/clip_scorer.py`
- **Features to Score:**
  - Visual: Face presence, motion energy, color variance, object detection (YOLO)
  - Audio: Speech density, volume dynamics, silence ratio, music detection
  - Text: Keyword density (from Whisper), sentiment, question/hook detection
  - Engagement: Retention curve prediction, hook strength (first 3s)
- **Output:** Score 0-1 per segment with breakdown

### Task 2.4: Write Unit Tests
- **Files:** Create `tests/unit/test_scene_detect.py`, `tests/unit/test_clip_scorer.py`

---

## Stage 3: Smart Reframe (16:9 → 9:16) (`src/autoclip/pipeline/stages/smart_reframe.py`)

**Objective:** Convert landscape to vertical by intelligently tracking subjects.

### Task 3.1: Create Smart Reframe Stage Skeleton
- **Files:** Create `src/autoclip/pipeline/stages/smart_reframe.py`

### Task 3.2: Implement Face/Person Tracking
- **Files:** Create `src/autoclip/ai/face_tracker.py`
- **Approach:** MediaPipe Face Detection + YOLOv8 person tracking
- **Output:** Bounding box trajectory per frame

### Task 3.3: Implement Crop Calculation Logic
- **Files:** Create `src/autoclip/video/reframe.py`
- **Algorithm:**
  1. Track primary subject (face/person) across frames
  2. Calculate 9:16 crop window centered on subject
  3. Smooth trajectory (Kalman filter or exponential moving average)
  4. Handle edge cases: multiple subjects, subject exit, fast motion
  5. Fallback: center crop with blur padding if no subject

### Task 3.4: FFmpeg Filter Graph for Reframe
- **Files:** Modify `src/autoclip/video/ffmpeg_wrapper.py`
- **Filter:** `crop=ih*9/16:ih:x='...':y='...'` with dynamic x,y from trajectory
- **Options:** Blur padding (`gblur`), letterbox, or background fill

### Task 3.5: Write Unit Tests
- **Files:** Create `tests/unit/test_reframe.py`

---

## Stage 4: Clip Selection (`src/autoclip/pipeline/stages/clip_select.py`)

**Objective:** Select best clips from scored segments, apply platform constraints.

### Task 4.1: Create Clip Selection Stage Skeleton
- **Files:** Create `src/autoclip/pipeline/stages/clip_select.py`

### Task 4.2: Implement Selection Algorithm
- **Files:** Modify `src/autoclip/pipeline/stages/clip_select.py`
- **Logic:**
  1. Filter segments by minimum score threshold
  2. Enforce duration limits per platform (Shorts: ≤60s, TikTok: ≤180s, Reels: ≤90s)
  3. Non-maximum suppression (avoid overlapping clips)
  4. Diversity selection (different topics/speakers)
  5. Rank by composite score: viral_score * platform_fit * diversity_bonus

### Task 4.3: Generate Clip Manifests
- **Output:** JSON manifest per clip with timestamps, scores, platform targets

### Task 4.4: Write Unit Tests
- **Files:** Create `tests/unit/test_clip_select.py`

---

## Stage 5: Caption Generation & Burn-in (`src/autoclip/pipeline/stages/caption.py`)

**Objective:** Transcribe audio, generate styled captions, burn into video.

### Task 5.1: Create Caption Stage Skeleton
- **Files:** Create `src/autoclip/pipeline/stages/caption.py`

### Task 5.2: Implement Whisper Transcription
- **Files:** Create `src/autoclip/ai/whisper_wrapper.py`
- **Model:** `base` or `small` for speed, `medium` for accuracy
- **Output:** Word-level timestamps, segments, language detection

### Task 5.3: Implement Caption Styling Engine
- **Files:** Create `src/autoclip/video/caption_burn.py`
- **Features:**
  - Per-platform styles (config/styles/captions.yaml)
  - Font, size, color, outline, shadow, position
  - Karaoke-style word highlighting
  - Emoji support, profanity filtering
  - Safe zone awareness (avoid UI elements on each platform)

### Task 5.4: FFmpeg Burn-in Filter
- **Files:** Modify `src/autoclip/video/ffmpeg_wrapper.py`
- **Filter:** `drawtext` with per-word timing, or pre-render frames + overlay

### Task 5.5: Write Unit Tests
- **Files:** Create `tests/unit/test_caption.py`

---

## Stage 6: Multi-Platform Upload (`src/autoclip/pipeline/stages/upload.py`)

**Objective:** Upload final clips to YouTube Shorts, TikTok, Facebook Reels.

### Task 6.1: Create Platform Abstraction
- **Files:** Create `src/autoclip/platforms/base.py`
- **Interface:** `upload(video_path, metadata) -> UploadResult`

### Task 6.2: Implement YouTube Shorts Upload
- **Files:** Create `src/autoclip/platforms/youtube.py`
- **API:** YouTube Data API v3 (videos.insert with `short` category)
- **Auth:** OAuth 2.0 with refresh tokens
- **Metadata:** Title, description, tags, thumbnail, privacy status

### Task 6.3: Implement TikTok Upload
- **Files:** Create `src/autoclip/platforms/tiktok.py`
- **API:** TikTok Content Posting API
- **Auth:** OAuth 2.0 (creator marketplace or login kit)
- **Constraints:** Video specs, hashtag limits, privacy settings

### Task 6.4: Implement Facebook Reels Upload
- **Files:** Create `src/autoclip/platforms/facebook.py`
- **API:** Facebook Graph API (video.reels)
- **Auth:** Page access token + Instagram Business account
- **Metadata:** Caption, cover, sharing options

### Task 6.5: Implement Retry & Error Handling
- **Files:** Modify `src/autoclip/pipeline/stages/upload.py`
- **Features:** Exponential backoff, quota management, partial failure recovery

### Task 6.6: Write Unit Tests
- **Files:** Create `tests/unit/test_upload.py` (mock APIs)

---

## Orchestration & Queue System (`src/autoclip/workers/`)

### Task 7.1: Redis + RQ Queue Setup
- **Files:** Create `src/autoclip/workers/queue.py`, `src/autoclip/workers/tasks.py`
- **Jobs:** Pipeline job with stages, priorities, retries
- **Monitoring:** Job status, progress, errors

### Task 7.2: Pipeline Orchestrator
- **Files:** Create `src/autoclip/pipeline/orchestrator.py`
- **Flow:** Chain stages, pass data, handle failures, checkpointing

### Task 7.3: Scheduler for Recurring Jobs
- **Files:** Create `src/autoclip/workers/scheduler.py`
- **Features:** Cron-style channel monitoring, new video detection

### Task 7.4: Database Models (SQLAlchemy + Alembic)
- **Files:** Create `src/autoclip/models/` (if using DB)
- **Tables:** Jobs, Clips, Sources, Analytics, PlatformAccounts

---

## FastAPI Backend & Dashboard (`src/autoclip/api/`, `src/autoclip/dashboard/`, `frontend/`)

### Task 8.1: FastAPI App with Routes
- **Files:** Create `src/autoclip/api/main.py`, route modules
- **Endpoints:**
  - `POST /jobs` - Create processing job
  - `GET /jobs/{id}` - Job status + progress
  - `GET /jobs` - List with filters
  - `POST /sources` - Add YouTube channel/URL
  - `GET /clips` - Clip library with previews
  - `GET /analytics` - Performance metrics

### Task 8.2: React + Tailwind Dashboard
- **Files:** Create `frontend/` with Vite + React + Tailwind
- **Pages:**
  - Dashboard: Overview stats, recent jobs
  - Job Monitor: Real-time progress, logs, retry
  - Clip Library: Grid view, filter, preview, re-upload
  - Sources: Channel management, auto-fetch settings
  - Analytics: Views, engagement per platform/clip
  - Settings: Platform auth, caption styles, thresholds

### Task 8.3: WebSocket for Real-Time Updates
- **Files:** Add WebSocket endpoint in FastAPI, React hook
- **Events:** Job progress, stage completion, errors

---

## Configuration System (`config/`)

### Task 9.1: Settings Management
- **Files:** Create `src/autoclip/config.py` (Pydantic BaseSettings)
- **Sources:** YAML files + environment variables
- **Validation:** Platform credentials, paths, thresholds

### Task 9.2: Platform-Specific Configs
- **Files:** Create `config/platforms.yaml`
- **Content:** API endpoints, rate limits, video specs per platform

### Task 9.3: Caption Styling Config
- **Files:** Create `config/styles/captions.yaml`
- **Per-Platform:** Font, colors, position, safe zones, animations

### Task 9.4: Branding Config
- **Files:** Create `config/styles/branding.yaml`
- **Content:** Watermarks, intro/outro clips, logo overlay

---

## Testing & Verification

### Task 10.1: Unit Test Suite
- **Files:** `tests/unit/` for each module
- **Coverage Target:** ≥80%

### Task 10.2: Integration Tests
- **Files:** `tests/integration/test_pipeline.py`
- **Flow:** Full pipeline with test video fixture

### Task 10.3: End-to-End Test
- **Files:** `tests/e2e/test_full_flow.py`
- **Scenario:** Real YouTube URL → all 3 platforms

### Task 10.4: Performance Benchmarks
- **Metrics:** Processing time per minute of video, memory usage

---

## Deployment & Operations

### Task 11.1: Dockerfile & Docker Compose
- **Files:** Create `Dockerfile`, `docker-compose.yml`
- **Services:** api, worker, redis, postgres (optional), frontend

### Task 11.2: Systemd Service Files
- **Files:** Create `deploy/autoclip-api.service`, `autoclip-worker.service`

### Task 11.3: Monitoring & Logging
- **Files:** Configure structured logging, Prometheus metrics, Grafana dashboards

### Task 11.4: Backup & Cleanup Scripts
- **Files:** Create `scripts/cleanup.py` (temp files, old jobs)

### Task 11.5: Documentation
- **Files:** `docs/DEPLOYMENT.md`, `docs/CONFIGURATION.md`, `docs/API.md`
