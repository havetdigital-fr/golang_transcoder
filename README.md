# gpu-transcoder

Microservice Go (Go 1.22+) pour transcoder 8K→4K via FFmpeg + NVIDIA (NVDEC/NVENC), avec ordonnanceur multi-GPU et isolation par `CUDA_VISIBLE_DEVICES`.

## Démarrage rapide (docker-compose)

- Prérequis: driver NVIDIA + `nvidia-container-toolkit`.

```bash
docker compose up --build
```

Appliquer les migrations:

```bash
psql "postgres://postgres:postgres@localhost:5432/transcoder?sslmode=disable" -f migrations/001_init.sql
```

## Configuration (env)

- `DB_DSN` (obligatoire)
- `HTTP_ADDR` (default `:8080`)
- `MAX_CONCURRENT_JOBS` (0 = auto)
- `GPU_SLOTS_PER_GPU` (default `1`)
- `GPU_SCHED_POLICY` (`least_loaded|round_robin`)
- `WORK_DIR`, `TMP_DIR`
- `JOB_TIMEOUT` (default `8h`)
- `MAX_RETRIES` (default `2`)
- `API_KEY` (si défini, header `X-API-Key` requis)
- `FFMPEG_PATH` (default `ffmpeg`), `FFPROBE_PATH` (default `ffprobe`)
- `NVIDIA_SMI_PATH` (default `nvidia-smi`)
- `DOWNLOAD_MAX_BYTES`
- `FILE_ALLOWED_ROOTS` (CSV, optionnel) pour restreindre les `file://...`
- `URL_ALLOWLIST_HOSTS` (CSV, optionnel) pour restreindre `http(s)://...` (hostname exact)

## API

### Créer un job

```bash
curl -sS -X POST http://localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: change-me' \
  -d '{
    "input_url":"file:///data/in.mkv",
    "output_url":"file:///data/out.mp4",
    "preset":"4k_hevc_nvenc",
    "gpu_affinity":{"prefer_gpu_ids":[0,2],"require_gpu_ids":[],"max_parallel_on_same_gpu":1},
    "metadata":{"source":"demo"}
  }'
```

### Lire un job

```bash
curl -sS http://localhost:8080/v1/jobs/<job_id>
```

### Lister

```bash
curl -sS 'http://localhost:8080/v1/jobs?status=QUEUED&limit=50&offset=0'
```

### Annuler

```bash
curl -sS -X POST http://localhost:8080/v1/jobs/<job_id>/cancel
```

### Santé / métriques

- `GET /healthz`
- `GET /readyz`
- `GET /metrics`
- `GET /v1/gpus` (slots par GPU)

## Notes de tuning

- `GPU_SLOTS_PER_GPU=1` (recommandé pour 8K→4K NVENC lourd), monter à 2+ uniquement si vous avez validé la VRAM et la saturation encode.
- `MAX_CONCURRENT_JOBS=0` laisse le service dériver de `GPU_SLOTS_PER_GPU * nbGPU`.

## Remarques

- L’isolement GPU est appliqué via `CUDA_VISIBLE_DEVICES=<gpu_id>`.
- Pour une politique `best_fit_memory`, il faut intégrer la VRAM libre (non inclus ici).
