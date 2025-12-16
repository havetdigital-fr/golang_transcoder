CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  priority INT NOT NULL DEFAULT 0,
  input_url TEXT NOT NULL,
  output_url TEXT NOT NULL,
  preset TEXT NOT NULL,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  gpu_affinity JSONB NOT NULL DEFAULT '{}'::jsonb,
  gpu_id INT,
  attempt INT NOT NULL DEFAULT 0,
  run_after TIMESTAMPTZ,
  error TEXT,
  ffmpeg_cmd TEXT,
  progress_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS jobs_status_run_after_idx ON jobs(status, run_after, priority DESC, created_at);
CREATE INDEX IF NOT EXISTS jobs_created_at_idx ON jobs(created_at);
CREATE INDEX IF NOT EXISTS jobs_gpu_id_idx ON jobs(gpu_id);

CREATE TABLE IF NOT EXISTS job_events (
  id BIGSERIAL PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  type TEXT NOT NULL,
  message JSONB
);

CREATE INDEX IF NOT EXISTS job_events_job_id_ts_idx ON job_events(job_id, ts);
