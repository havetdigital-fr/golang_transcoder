package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"gpu-transcoder/internal/db"
	"gpu-transcoder/internal/ffmpeg"
	"gpu-transcoder/internal/gpu"
	"gpu-transcoder/internal/metrics"
	"gpu-transcoder/internal/storage"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	Logger           *slog.Logger
	DB               *pgxpool.Pool
	Metrics          *metrics.Metrics
	GPUs             []gpu.GPU
	GPUSlotsPerGPU   int
	MaxConcurrent    int
	Policy           string
	JobTimeout       time.Duration
	MaxRetries       int
	WorkDir          string
	TmpDir           string
	FFmpegPath       string
	FFprobePath      string
	DownloadMaxBytes int64
	FileAllowedRoots []string
}

type Scheduler struct {
	cfg     Config
	global  chan struct{}
	gmu     sync.Mutex
	gpus    []gpuState
	rrNext  int
	procsMu sync.Mutex
	procs   map[string]context.CancelFunc
}

type gpuState struct {
	gpu  gpu.GPU
	slots chan struct{}
	inUse int
}

func New(cfg Config) *Scheduler {
	if cfg.GPUSlotsPerGPU <= 0 {
		cfg.GPUSlotsPerGPU = 1
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = cfg.GPUSlotsPerGPU * max(1, len(cfg.GPUs))
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	s := &Scheduler{cfg: cfg, global: make(chan struct{}, cfg.MaxConcurrent), procs: map[string]context.CancelFunc{}}
	for i := 0; i < cfg.MaxConcurrent; i++ {
		s.global <- struct{}{}
	}

	for _, g := range cfg.GPUs {
		ch := make(chan struct{}, cfg.GPUSlotsPerGPU)
		for i := 0; i < cfg.GPUSlotsPerGPU; i++ {
			ch <- struct{}{}
		}
		s.gpus = append(s.gpus, gpuState{gpu: g, slots: ch})
		cfg.Metrics.GPUSlotsTotal.WithLabelValues(fmt.Sprintf("%d", g.ID)).Set(float64(cfg.GPUSlotsPerGPU))
		cfg.Metrics.GPUSlotsInUse.WithLabelValues(fmt.Sprintf("%d", g.ID)).Set(0)
	}

	return s
}

func (s *Scheduler) Run(ctx context.Context) {
	_ = os.MkdirAll(s.cfg.WorkDir, 0o755)
	_ = os.MkdirAll(s.cfg.TmpDir, 0o755)

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

func (s *Scheduler) tick(ctx context.Context) {
	if s.cfg.DB == nil {
		return
	}

	if n, err := db.CountQueued(ctx, s.cfg.DB); err == nil {
		s.cfg.Metrics.QueueDepth.Set(float64(n))
	}

	select {
	case <-s.global:
		// capacity ok
	default:
		return
	}

	job, gpuID, release, err := s.tryDispatchOne(ctx)
	if err != nil {
		s.global <- struct{}{}
		return
	}
	if job.ID == "" {
		s.global <- struct{}{}
		return
	}

	go func() {
		defer func() {
			release()
			s.global <- struct{}{}
		}()
		s.execute(ctx, job, gpuID)
	}()
}

func (s *Scheduler) tryDispatchOne(ctx context.Context) (db.Job, int, func(), error) {
	tx, err := s.cfg.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return db.Job{}, 0, func() {}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	updatedOnly := false

	rows, err := tx.Query(ctx, dispatchSelectSQL)
	if err != nil {
		return db.Job{}, 0, func() {}, err
	}
	defer rows.Close()

	candidates := make([]db.Job, 0, 10)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return db.Job{}, 0, func() {}, err
		}
		candidates = append(candidates, j)
	}
	if err := rows.Err(); err != nil {
		return db.Job{}, 0, func() {}, err
	}
	if len(candidates) == 0 {
		return db.Job{}, 0, func() {}, nil
	}

	for _, j := range candidates {
		gpuID, release, ok, reason := s.tryAcquireGPU(j)
		if !ok && reason == "no_required_gpus" {
			_, _ = tx.Exec(ctx, `
UPDATE jobs
SET status='FAILED', error=$2, updated_at=now(), finished_at=now()
WHERE id=$1 AND status='QUEUED'
`, j.ID, "gpu_affinity.require_gpu_ids does not match any discovered GPU")
			_ = db.InsertEvent(ctx, tx, j.ID, "FAILED", mustJSON(map[string]any{"reason": reason}))
			updatedOnly = true
			continue
		}
		if !ok {
			continue
		}

		_, err := tx.Exec(ctx, `
UPDATE jobs
SET status='DISPATCHED', gpu_id=$2, updated_at=now()
WHERE id=$1 AND status='QUEUED'
`, j.ID, gpuID)
		if err != nil {
			release()
			return db.Job{}, 0, func() {}, err
		}

		_ = db.InsertEvent(ctx, tx, j.ID, "DISPATCHED", mustJSON(map[string]any{"gpu_id": gpuID}))
		if err := tx.Commit(ctx); err != nil {
			release()
			return db.Job{}, 0, func() {}, err
		}
		return j, gpuID, release, nil
	}

	if updatedOnly {
		_ = tx.Commit(ctx)
	}
	return db.Job{}, 0, func() {}, nil
}

const dispatchSelectSQL = `
SELECT id, status, priority, input_url, output_url, preset, metadata, gpu_affinity, gpu_id, attempt, run_after, error, ffmpeg_cmd,
       progress_seconds, created_at, updated_at, started_at, finished_at
FROM jobs
WHERE status = 'QUEUED' AND (run_after IS NULL OR run_after <= now())
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 10
`

func scanJob(r interface{ Scan(dest ...any) error }) (db.Job, error) {
	var j db.Job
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
		return db.Job{}, err
	}
	j.Status = db.JobStatus(status)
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

func (s *Scheduler) tryAcquireGPU(j db.Job) (int, func(), bool, string) {
	require := j.GPUAffinity.RequireGPUIds
	prefer := j.GPUAffinity.PreferGPUIds
	maxPar := j.GPUAffinity.MaxParallelOnSameGPU
	if maxPar <= 0 {
		maxPar = 1
	}

	allowed := s.allowedGPUIndices(require)
	if len(require) > 0 && len(allowed) == 0 {
		return 0, func() {}, false, "no_required_gpus"
	}
	if allowed == nil {
		allowed = make([]int, 0, len(s.gpus))
		for i := range s.gpus {
			allowed = append(allowed, i)
		}
	}

	order := s.pickOrder(allowed, prefer)
	for _, idx := range order {
		s.gmu.Lock()
		gs := &s.gpus[idx]
		if gs.inUse >= maxPar {
			s.gmu.Unlock()
			continue
		}
		select {
		case <-gs.slots:
			gs.inUse++
			s.cfg.Metrics.GPUSlotsInUse.WithLabelValues(fmt.Sprintf("%d", gs.gpu.ID)).Set(float64(gs.inUse))
			s.gmu.Unlock()
			gpuID := gs.gpu.ID
			released := false
			release := func() {
				s.gmu.Lock()
				defer s.gmu.Unlock()
				if released {
					return
				}
				released = true
				gs.inUse--
				gs.slots <- struct{}{}
				s.cfg.Metrics.GPUSlotsInUse.WithLabelValues(fmt.Sprintf("%d", gs.gpu.ID)).Set(float64(gs.inUse))
			}
			return gpuID, release, true, ""
		default:
			s.gmu.Unlock()
			continue
		}
	}

	return 0, func() {}, false, ""
}

func (s *Scheduler) allowedGPUIndices(require []int) []int {
	if len(require) == 0 {
		return nil
	}
	set := map[int]struct{}{}
	for _, id := range require {
		set[id] = struct{}{}
	}
	idx := []int{}
	for i, gs := range s.gpus {
		if _, ok := set[gs.gpu.ID]; ok {
			idx = append(idx, i)
		}
	}
	return idx
}

func (s *Scheduler) pickOrder(allowedIdx []int, preferGPUIds []int) []int {
	// build preferred indices first.
	prefSet := map[int]struct{}{}
	for _, id := range preferGPUIds {
		prefSet[id] = struct{}{}
	}

	preferred := []int{}
	others := []int{}
	for _, idx := range allowedIdx {
		if _, ok := prefSet[s.gpus[idx].gpu.ID]; ok {
			preferred = append(preferred, idx)
		} else {
			others = append(others, idx)
		}
	}

	order := append([]int{}, preferred...)
	order = append(order, s.orderByPolicy(others)...)
	return order
}

func (s *Scheduler) orderByPolicy(idxs []int) []int {
	s.gmu.Lock()
	defer s.gmu.Unlock()

	switch s.cfg.Policy {
	case "round_robin":
		out := make([]int, 0, len(idxs))
		if len(idxs) == 0 {
			return out
		}
		start := s.rrNext % len(idxs)
		for i := 0; i < len(idxs); i++ {
			out = append(out, idxs[(start+i)%len(idxs)])
		}
		s.rrNext = (s.rrNext + 1) % int(math.Max(1, float64(len(idxs))))
		return out
	case "least_loaded", "best_fit_memory":
		// best_fit_memory would require VRAM free querying; we keep least_loaded.
		out := append([]int{}, idxs...)
		// simple selection sort by inUse
		for i := 0; i < len(out); i++ {
			best := i
			for j := i + 1; j < len(out); j++ {
				if s.gpus[out[j]].inUse < s.gpus[out[best]].inUse {
					best = j
				}
			}
			out[i], out[best] = out[best], out[i]
		}
		return out
	default:
		return idxs
	}
}

func (s *Scheduler) execute(parent context.Context, j db.Job, gpuID int) {
	ctx := parent
	if s.cfg.JobTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, s.cfg.JobTimeout)
		defer cancel()
	}

	execCtx, cancel := context.WithCancel(ctx)
	s.procsMu.Lock()
	s.procs[j.ID] = cancel
	s.procsMu.Unlock()
	defer func() {
		s.procsMu.Lock()
		delete(s.procs, j.ID)
		s.procsMu.Unlock()
	}()

	started := time.Now()
	attempt := j.Attempt + 1

	_, _ = s.cfg.DB.Exec(execCtx, `
UPDATE jobs
SET status='RUNNING', started_at=COALESCE(started_at, now()), attempt=$2, updated_at=now()
WHERE id=$1
`, j.ID, attempt)

	work := filepath.Join(s.cfg.WorkDir, j.ID)
	tmp := filepath.Join(s.cfg.TmpDir, j.ID)
	_ = os.MkdirAll(work, 0o755)
	_ = os.MkdirAll(tmp, 0o755)
	defer os.RemoveAll(tmp)

	inPath, cleanupIn, err := storage.ResolveInput(execCtx, storage.InputConfig{
		JobID:           j.ID,
		InputURL:        j.InputURL,
		TmpDir:          tmp,
		DownloadMaxBytes: s.cfg.DownloadMaxBytes,
		FileAllowedRoots: s.cfg.FileAllowedRoots,
	})
	if err != nil {
		s.failOrRetry(execCtx, j, attempt, started, fmt.Errorf("input resolve: %w", err))
		return
	}
	defer cleanupIn()

	outPath, finalizeOut, err := storage.PrepareOutput(execCtx, storage.OutputConfig{
		JobID:            j.ID,
		OutputURL:        j.OutputURL,
		WorkDir:          work,
		FileAllowedRoots: s.cfg.FileAllowedRoots,
	})
	if err != nil {
		s.failOrRetry(execCtx, j, attempt, started, fmt.Errorf("output prepare: %w", err))
		return
	}
	defer finalizeOut(false)

	probe, _ := ffmpeg.Probe(execCtx, s.cfg.FFprobePath, inPath)
	cmd := ffmpeg.Build(ffmpeg.BuildRequest{
		FFmpegPath: s.cfg.FFmpegPath,
		Preset:     j.Preset,
		InputPath:  inPath,
		OutputPath: outPath,
		Is10Bit:    probe.Is10Bit,
	})

	cmd.Env = append(os.Environ(), fmt.Sprintf("CUDA_VISIBLE_DEVICES=%d", gpuID))

	_, _ = s.cfg.DB.Exec(execCtx, `UPDATE jobs SET ffmpeg_cmd=$2, updated_at=now() WHERE id=$1`, j.ID, cmd.String())

	progress := func(seconds float64) {
		_, _ = s.cfg.DB.Exec(execCtx, `UPDATE jobs SET progress_seconds=$2, updated_at=now() WHERE id=$1`, j.ID, seconds)
	}

	err = ffmpeg.Run(execCtx, cmd, progress)
	if errors.Is(err, context.Canceled) {
		_ = s.setFinal(execCtx, j.ID, db.StatusCancelled, started, time.Now(), "cancelled")
		s.cfg.Metrics.JobsTotal.WithLabelValues(string(db.StatusCancelled)).Inc()
		s.cfg.Metrics.JobDuration.WithLabelValues(j.Preset, string(db.StatusCancelled)).Observe(time.Since(started).Seconds())
		return
	}
	if err != nil {
		s.cfg.Metrics.FFmpegFailures.WithLabelValues("ffmpeg").Inc()
		s.failOrRetry(execCtx, j, attempt, started, err)
		return
	}

	if err := finalizeOut(true); err != nil {
		s.failOrRetry(execCtx, j, attempt, started, fmt.Errorf("output finalize: %w", err))
		return
	}

	_ = s.setFinal(execCtx, j.ID, db.StatusSucceeded, started, time.Now(), "")
	s.cfg.Metrics.JobsTotal.WithLabelValues(string(db.StatusSucceeded)).Inc()
	s.cfg.Metrics.JobDuration.WithLabelValues(j.Preset, string(db.StatusSucceeded)).Observe(time.Since(started).Seconds())

	cleanupIn()
}

func (s *Scheduler) failOrRetry(ctx context.Context, j db.Job, attempt int, started time.Time, err error) {
	msg := err.Error()
	finished := time.Now()

	if attempt <= s.cfg.MaxRetries {
		backoff := time.Duration(math.Min(60, math.Pow(2, float64(attempt-1)))) * time.Second
		runAfter := time.Now().Add(backoff)
		_, _ = s.cfg.DB.Exec(ctx, `
UPDATE jobs
SET status='QUEUED', run_after=$2, error=$3, updated_at=now(), gpu_id=NULL
WHERE id=$1
`, j.ID, runAfter, msg)
		s.cfg.Logger.Warn("job failed, retry scheduled", "job_id", j.ID, "attempt", attempt, "run_after", runAfter, "err", msg)
		return
	}

	_ = s.setFinal(ctx, j.ID, db.StatusFailed, started, finished, msg)
	s.cfg.Metrics.JobsTotal.WithLabelValues(string(db.StatusFailed)).Inc()
	s.cfg.Metrics.JobDuration.WithLabelValues(j.Preset, string(db.StatusFailed)).Observe(time.Since(started).Seconds())
	return
}

func (s *Scheduler) setFinal(ctx context.Context, id string, st db.JobStatus, started, finished time.Time, errMsg string) error {
	_, err := s.cfg.DB.Exec(ctx, `
UPDATE jobs
SET status=$2, error=NULLIF($3,''), finished_at=now(), updated_at=now()
WHERE id=$1
`, id, string(st), errMsg)
	return err
}

func (s *Scheduler) Cancel(jobID string) bool {
	s.procsMu.Lock()
	cancel := s.procs[jobID]
	s.procsMu.Unlock()
	if cancel != nil {
		cancel()
		return true
	}
	return false
}

type GPUStatus struct {
	ID         int    `json:"gpu_id"`
	UUID       string `json:"uuid"`
	Name       string `json:"name"`
	MemTotal   int64  `json:"mem_total_bytes"`
	SlotsTotal int    `json:"slots_total"`
	SlotsInUse int    `json:"slots_in_use"`
}

func (s *Scheduler) GPUStatuses() []GPUStatus {
	s.gmu.Lock()
	defer s.gmu.Unlock()
	out := make([]GPUStatus, 0, len(s.gpus))
	for _, gs := range s.gpus {
		out = append(out, GPUStatus{
			ID:         gs.gpu.ID,
			UUID:       gs.gpu.UUID,
			Name:       gs.gpu.Name,
			MemTotal:   gs.gpu.MemTotal,
			SlotsTotal: cap(gs.slots),
			SlotsInUse: gs.inUse,
		})
	}
	return out
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func ValidateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	switch u.Scheme {
	case "file", "http", "https":
		return nil
	default:
		return fmt.Errorf("unsupported scheme: %s", u.Scheme)
	}
}
