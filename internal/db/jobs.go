package db

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type JobStatus string

const (
	StatusQueued     JobStatus = "QUEUED"
	StatusDispatched JobStatus = "DISPATCHED"
	StatusRunning    JobStatus = "RUNNING"
	StatusSucceeded  JobStatus = "SUCCEEDED"
	StatusFailed     JobStatus = "FAILED"
	StatusCancelled  JobStatus = "CANCELLED"
)

type GPUAffinity struct {
	PreferGPUIds          []int `json:"prefer_gpu_ids,omitempty"`
	RequireGPUIds         []int `json:"require_gpu_ids,omitempty"`
	MaxParallelOnSameGPU  int   `json:"max_parallel_on_same_gpu,omitempty"`
}

type Job struct {
	ID              string
	Status          JobStatus
	Priority        int
	InputURL        string
	OutputURL       string
	Preset          string
	Metadata        map[string]string
	GPUAffinity     GPUAffinity
	GPUId           *int
	Attempt         int
	RunAfter        *time.Time
	Error           *string
	FFmpegCmd       *string
	ProgressSeconds float64
	CreatedAt       time.Time
	UpdatedAt       time.Time
	StartedAt       *time.Time
	FinishedAt      *time.Time
}

func InsertJob(ctx context.Context, pool *pgxpool.Pool, j Job) error {
	metaJSON, _ := json.Marshal(j.Metadata)
	affJSON, _ := json.Marshal(j.GPUAffinity)
	_, err := pool.Exec(ctx, `
INSERT INTO jobs (id, status, priority, input_url, output_url, preset, metadata, gpu_affinity, attempt)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
`, j.ID, string(j.Status), j.Priority, j.InputURL, j.OutputURL, j.Preset, string(metaJSON), string(affJSON), j.Attempt)
	return err
}

func GetJob(ctx context.Context, pool *pgxpool.Pool, id string) (Job, error) {
	row := pool.QueryRow(ctx, `
SELECT id, status, priority, input_url, output_url, preset, metadata, gpu_affinity, gpu_id, attempt, run_after, error, ffmpeg_cmd,
       progress_seconds, created_at, updated_at, started_at, finished_at
FROM jobs
WHERE id = $1
`, id)
	return scanJob(row)
}

type jobRow interface{ Scan(dest ...any) error }

func scanJob(r jobRow) (Job, error) {
	var j Job
	var status string
	var metaRaw []byte
	var affRaw []byte
	if err := r.Scan(
		&j.ID,
		&status,
		&j.Priority,
		&j.InputURL,
		&j.OutputURL,
		&j.Preset,
		&metaRaw,
		&affRaw,
		&j.GPUId,
		&j.Attempt,
		&j.RunAfter,
		&j.Error,
		&j.FFmpegCmd,
		&j.ProgressSeconds,
		&j.CreatedAt,
		&j.UpdatedAt,
		&j.StartedAt,
		&j.FinishedAt,
	); err != nil {
		return Job{}, err
	}
	j.Status = JobStatus(status)
	if len(metaRaw) > 0 {
		_ = json.Unmarshal(metaRaw, &j.Metadata)
	}
	if j.Metadata == nil {
		j.Metadata = map[string]string{}
	}
	if len(affRaw) > 0 {
		_ = json.Unmarshal(affRaw, &j.GPUAffinity)
	}
	return j, nil
}

func ListJobs(ctx context.Context, pool *pgxpool.Pool, f ListFilter) ([]Job, error) {
	args := []any{}
	where := "WHERE 1=1"
	if f.Status != "" {
		args = append(args, string(f.Status))
		where += " AND status = $" + itoa(len(args))
	}
	if f.Preset != "" {
		args = append(args, f.Preset)
		where += " AND preset = $" + itoa(len(args))
	}
	if f.GPUId != nil {
		args = append(args, *f.GPUId)
		where += " AND gpu_id = $" + itoa(len(args))
	}
	if f.CreatedAfter != nil {
		args = append(args, *f.CreatedAfter)
		where += " AND created_at >= $" + itoa(len(args))
	}
	limit := f.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	offset := f.Offset
	args = append(args, limit)
	limitArg := len(args)
	args = append(args, offset)
	offsetArg := len(args)

	q := `
SELECT id, status, priority, input_url, output_url, preset, metadata, gpu_affinity, gpu_id, attempt, run_after, error, ffmpeg_cmd,
       progress_seconds, created_at, updated_at, started_at, finished_at
FROM jobs
` + where + `
ORDER BY created_at DESC
LIMIT $` + itoa(limitArg) + ` OFFSET $` + itoa(offsetArg) + `
`

	rows, err := pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

type ListFilter struct {
	Status       JobStatus
	Preset       string
	GPUId        *int
	CreatedAfter *time.Time
	Limit        int
	Offset       int
}

func itoa(i int) string {
	// small, avoids fmt.
	b := []byte{}
	if i == 0 {
		return "0"
	}
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}

func InsertEvent(ctx context.Context, tx pgx.Tx, jobID, typ string, msg []byte) error {
	_, err := tx.Exec(ctx, `INSERT INTO job_events(job_id,type,message) VALUES ($1,$2,$3)`, jobID, typ, msg)
	return err
}

func CountQueued(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE status = 'QUEUED' AND (run_after IS NULL OR run_after <= now())`).Scan(&n)
	return n, err
}
