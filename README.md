# AutoClip

**Automated viral clip extraction and publishing pipeline** — Transform landscape videos into vertical shorts for YouTube Shorts, TikTok, and Facebook Reels.

## Features

- 🎬 **Smart Ingest** — Download videos from YouTube with metadata extraction
- 🔍 **AI Scene Detection** — Automatic scene boundary detection with viral scoring
- 📱 **Smart Reframe (16:9 → 9:16)** — Intelligent subject tracking (face/YOLO) with smooth camera motion
- ✂️ **Clip Selection** — Platform-optimized clip selection with diversity (NMS)
- 💬 **Auto-Captioning** — Whisper-based transcription with word-level timing and styling
- 🎨 **Video Rendering** — FFmpeg-powered rendering with captions, branding, platform-specific encoding
- 🚀 **Multi-Platform Upload** — YouTube Shorts, TikTok, Facebook Reels API integration
- ⏰ **Channel Scheduler** — Periodic monitoring of YouTube channels for new content
- 📊 **Queue Management** — Redis-backed job queue with retries, priorities, and monitoring
- 🐳 **Docker Ready** — Containerized deployment with docker-compose

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌──────────────┐     ┌─────────────┐
│   YouTube   │────▶│   Ingest     │────▶│ Scene Detect │────▶│Smart Reframe│
│   / Local   │     │  (Download)  │     │  (Scoring)   │     │ (16:9→9:16) │
└─────────────┘     └──────────────┘     └──────────────┘     └──────┬──────┘
                                                                       │
┌─────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────▼──────┐
│  Upload     │◀────│  Rendering   │◀────│  Captioning  │◀────│ Clip Select │
│  (Multi)    │     │  (FFmpeg)    │     │  (Whisper)   │     │  (NMS)      │
└─────────────┘     └──────────────┘     └──────────────┘     └─────────────┘
```

## Quick Start

### Prerequisites

- Python 3.11+
- FFmpeg installed and in PATH
- Redis server (for queue management)
- YouTube API credentials (for uploads)

### Installation

```bash
# Clone and install
git clone https://github.com/yourusername/autoclip.git
cd autoclip

# Create virtual environment
python -m venv .venv
source .venv/bin/activate

# Install dependencies (with web UI)
pip install -e ".[dev,web]"

# Copy config and customize
cp config.example.yaml config.yaml
# Edit config.yaml with your settings
```

### Configuration

Edit `config.yaml` with your settings:

```yaml
storage:
  base_dir: "~/autoclip"

queue:
  redis_url: "redis://localhost:6379/0"

pipeline:
  captions:
    whisper_model: "base"  # tiny, base, small, medium, large
    whisper_device: "auto"  # auto, cpu, cuda, mps

branding:
  watermark:
    enabled: true
    image_path: "./assets/watermark.png"
```

Add channels to monitor in `config/channels.yaml`.

### Running

```bash
# Start Redis (if not running)
docker run -d -p 6379:6379 redis:7-alpine

# Process a single video
autoclip process "https://youtube.com/watch?v=VIDEO_ID" --wait

# Process a local file
autoclip process-local ./video.mp4 --title "My Video" --wait

# Run a worker to process queued jobs
autoclip worker --worker-id worker-1

# Run the channel scheduler (checks channels every 15 min)
autoclip run-scheduler

# Check system status
autoclip status

# Start web dashboard
autoclip api
# Dashboard: http://localhost:8000/
# API Docs: http://localhost:8000/docs
```

### Web Dashboard

The built-in FastAPI dashboard provides real-time monitoring and management:

**Features:**
- **Dashboard** (`/`) — Queue stats, active workers, recent jobs overview
- **Jobs** (`/jobs`) — Full job list with filtering, search, retry/delete actions
- **Channels** (`/channels`) — Add/edit/remove monitored YouTube channels, trigger checks
- **Real-time updates** — WebSocket-powered live stats
- **REST API** — Full programmatic access at `/api/*`
- **API Documentation** — Swagger UI at `/docs`, ReDoc at `/redoc`

```bash
# Start with auto-reload for development
autoclip api --reload

# Custom host/port
autoclip api --host 0.0.0.0 --port 8080
```

**API Endpoints:**
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/status` | System health & queue stats |
| GET | `/api/queue/stats` | Detailed queue statistics |
| GET | `/api/jobs` | List jobs (filterable by status) |
| GET | `/api/jobs/{id}` | Job details |
| POST | `/api/jobs` | Create new job from URL |
| POST | `/api/jobs/{id}/retry` | Retry failed job |
| DELETE | `/api/jobs/{id}` | Delete job |
| GET | `/api/channels` | List monitored channels |
| POST | `/api/channels` | Add channel to monitor |
| DELETE | `/api/channels/{id}` | Remove channel |
| POST | `/api/channels/check` | Trigger immediate channel check |
| GET | `/api/metrics` | Prometheus metrics |
| GET | `/health` | Health check endpoint |

### Docker Deployment

```bash
# Build and run with docker-compose
docker-compose up -d

# View logs
docker-compose logs -f worker
docker-compose logs -f scheduler
```

## Commands

| Command | Description |
|---------|-------------|
| `autoclip process URL` | Process a YouTube video through the pipeline |
| `autoclip process-local FILE` | Process a local video file |
| `autoclip worker` | Run a pipeline worker |
| `autoclip run-scheduler` | Run the channel monitoring scheduler |
| `autoclip add-channel` | Add a channel to monitor |
| `autoclip list-channels` | List monitored channels |
| `autoclip check-now` | Trigger immediate channel check |
| `autoclip status` | Show queue and system status |
| `autoclip init-config` | Generate default config.yaml |
| `autoclip api` | Start web dashboard & REST API |

## Pipeline Stages

### 1. Ingest (`ingest.py`)
- Downloads video using yt-dlp
- Extracts metadata (title, description, duration, resolution)
- Validates video meets requirements

### 2. Scene Detection (`scene_detect.py`)
- Detects scene boundaries using ffmpeg scene detection
- Scores scenes for viral potential:
  - **Visual** (30%): Faces, motion, color variety
  - **Audio** (25%): Speech, music, energy
  - **Text** (15%): OCR-detected text
  - **Engagement** (30%): Duration, face/speech presence

### 3. Smart Reframe (`reframe.py`)
- Tracks primary subject (face detection or YOLO person detection)
- Smooths camera motion with exponential moving average
- Generates per-frame crop coordinates for 9:16 output
- Fallback: center crop or blur padding

### 4. Clip Selection (`select_clips.py`)
- Creates candidate clips from high-scoring scenes
- Selects per-platform (duration limits: Shorts 60s, TikTok 60s, Reels 90s)
- Applies Non-Maximum Suppression for temporal diversity

### 5. Captioning (`caption.py`)
- Extracts audio segment
- Transcribes with Whisper (word-level timestamps)
- Applies profanity filtering
- Formats for platform-specific styling

### 6. Rendering (`render.py`)
- Builds FFmpeg filter complex for:
  - Dynamic crop (smart reframe)
  - Scale to 1080x1920
  - Drawtext captions with styling
  - Watermark/branding overlay
- Platform-specific encoding (CRF, preset, codec)

### 7. Upload (`upload.py`)
- YouTube Shorts: Data API v3 resumable upload
- TikTok: Business API (placeholder)
- Facebook Reels: Graph API (placeholder)

## Configuration Reference

See `config.example.yaml` for all options.

Key settings:
- `pipeline.scene_detection.scoring_weights` — Adjust viral scoring
- `pipeline.smart_reframe.tracker` — "face", "yolo", or "center"
- `pipeline.clip_selection.platform_durations` — Max duration per platform
- `branding.watermark` — Watermark settings
- `scheduler.check_interval_minutes` — Channel check frequency

## Extending

### Adding a New Platform
1. Add platform to `Platform` enum in `models.py`
2. Add encoding config in `config.yaml`
3. Implement upload in `stages/upload.py`
4. Add caption style in `config.yaml`

### Custom Scene Scoring
Modify `SceneDetectionStage._score_scene()` in `stages/scene_detect.py` to add custom features.

### Custom Reframe Tracker
Implement `_detect_subject_at_time()` in `stages/reframe.py` for new tracking methods.

## Monitoring

- **Prometheus metrics** on port 9090 (when enabled)
- **Health checks** on `/health` endpoint
- **Structured JSON logging** for log aggregation
- **Queue stats** via `autoclip status`

## License

MIT License — see LICENSE for details.