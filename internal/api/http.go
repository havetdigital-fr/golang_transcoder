package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"gpu-transcoder/internal/db"
	"gpu-transcoder/internal/scheduler"
	"gpu-transcoder/internal/util"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Config struct {
	Logger        *slog.Logger
	DB            *pgxpool.Pool
	Sched         *scheduler.Scheduler
	M             any
	APIKey        string
	URLAllowlistHosts []string
	FFmpegPath    string
	NvidiaSMIPath string
	WorkDir       string
}

func New(cfg Config) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	r := chi.NewRouter()
	r.Use(requestID)
	r.Use(auth(cfg.APIKey))

	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	// readyz checks ffmpeg + nvidia-smi + db.
	r.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		if cfg.DB == nil {
			util.WriteError(w, 503, "db not configured")
			return
		}
		if err := cfg.DB.Ping(ctx); err != nil {
			util.WriteError(w, 503, "db ping failed")
			return
		}
		if err := exec.CommandContext(ctx, cfg.FFmpegPath, "-version").Run(); err != nil {
			util.WriteError(w, 503, "ffmpeg not available")
			return
		}
		if err := exec.CommandContext(ctx, cfg.NvidiaSMIPath, "-L").Run(); err != nil {
			util.WriteError(w, 503, "nvidia-smi not available")
			return
		}
		if ok := hasDiskSpace(cfg.WorkDir, 5<<30); !ok { // 5GiB minimal, configurable later
			util.WriteError(w, 503, "insufficient disk space")
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})

	r.Handle("/metrics", promhttp.Handler())

	r.Route("/v1", func(r chi.Router) {
		r.Post("/jobs", createJob(cfg))
		r.Get("/jobs/{id}", getJob(cfg))
		r.Get("/jobs", listJobs(cfg))
		r.Post("/jobs/{id}/cancel", cancelJob(cfg))
		r.Get("/gpus", listGPUs(cfg))
	})

	return r
}

type createJobReq struct {
	InputURL  string            `json:"input_url"`
	OutputURL string            `json:"output_url"`
	JobID     string            `json:"job_id"`
	Preset    string            `json:"preset"`
	Priority  int               `json:"priority"`
	Metadata  map[string]string `json:"metadata"`
	GPUAffinity db.GPUAffinity  `json:"gpu_affinity"`
}

func createJob(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req createJobReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			util.WriteError(w, 400, "invalid json")
			return
		}
		if req.InputURL == "" || req.OutputURL == "" {
			util.WriteError(w, 400, "input_url and output_url required")
			return
		}
		if err := validateURL(req.InputURL, cfg.URLAllowlistHosts); err != nil {
			util.WriteError(w, 400, err.Error())
			return
		}
		if err := validateURL(req.OutputURL, cfg.URLAllowlistHosts); err != nil {
			util.WriteError(w, 400, err.Error())
			return
		}

		id := strings.TrimSpace(req.JobID)
		if id == "" {
			id = uuid.NewString()
		}
		preset := req.Preset
		if preset == "" {
			preset = "4k_hevc_nvenc"
		}

		j := db.Job{
			ID:          id,
			Status:      db.StatusQueued,
			Priority:    req.Priority,
			InputURL:    req.InputURL,
			OutputURL:   req.OutputURL,
			Preset:      preset,
			Metadata:    req.Metadata,
			GPUAffinity: req.GPUAffinity,
		}
		if err := db.InsertJob(r.Context(), cfg.DB, j); err != nil {
			util.WriteError(w, 500, "db insert failed")
			return
		}
		util.WriteJSON(w, 201, map[string]any{"job_id": id, "status": j.Status})
	}
}

func getJob(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := chi.URLParam(r, "id")
		j, err := db.GetJob(r.Context(), cfg.DB, id)
		if err != nil {
			util.WriteError(w, 404, "not found")
			return
		}
		util.WriteJSON(w, 200, jobToJSON(j))
	}
}

func listJobs(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var f db.ListFilter
		if st := q.Get("status"); st != "" {
			f.Status = db.JobStatus(st)
		}
		f.Preset = q.Get("preset")
		if gpuStr := q.Get("gpu_id"); gpuStr != "" {
			if n, err := strconv.Atoi(gpuStr); err == nil {
				f.GPUId = &n
			}
		}
		if ca := q.Get("created_after"); ca != "" {
			if t, err := time.Parse(time.RFC3339, ca); err == nil {
				f.CreatedAfter = &t
			}
		}
		if lim := q.Get("limit"); lim != "" {
			if n, err := strconv.Atoi(lim); err == nil {
				f.Limit = n
			}
		}
		if off := q.Get("offset"); off != "" {
			if n, err := strconv.Atoi(off); err == nil {
				f.Offset = n
			}
		}

		jobs, err := db.ListJobs(r.Context(), cfg.DB, f)
		if err != nil {
			util.WriteError(w, 500, "db query failed")
			return
		}
		out := make([]any, 0, len(jobs))
		for _, j := range jobs {
			out = append(out, jobToJSON(j))
		}
		util.WriteJSON(w, 200, map[string]any{"items": out, "limit": f.Limit, "offset": f.Offset})
	}
}

func cancelJob(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := chi.URLParam(r, "id")
		// Always mark as cancelled in DB; if running, also cancel process.
		_, err := cfg.DB.Exec(r.Context(), `
UPDATE jobs
SET status='CANCELLED', updated_at=now(), finished_at=now()
WHERE id=$1 AND status IN ('QUEUED','DISPATCHED','RUNNING')
`, id)
		if err != nil {
			util.WriteError(w, 500, "db update failed")
			return
		}
		_ = cfg.Sched.Cancel(id)
		util.WriteJSON(w, 200, map[string]any{"job_id": id, "status": db.StatusCancelled})
	}
}

func listGPUs(cfg Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if cfg.Sched == nil {
			util.WriteError(w, 500, "scheduler not available")
			return
		}
		util.WriteJSON(w, 200, map[string]any{"items": cfg.Sched.GPUStatuses()})
	}
}

func jobToJSON(j db.Job) map[string]any {
	out := map[string]any{
		"job_id":           j.ID,
		"status":           j.Status,
		"priority":         j.Priority,
		"input_url":        j.InputURL,
		"output_url":       j.OutputURL,
		"preset":           j.Preset,
		"metadata":         j.Metadata,
		"gpu_affinity":     j.GPUAffinity,
		"gpu_id":           j.GPUId,
		"attempt":          j.Attempt,
		"error":            j.Error,
		"ffmpeg_cmd":        j.FFmpegCmd,
		"progress_seconds": j.ProgressSeconds,
		"created_at":       j.CreatedAt,
		"updated_at":       j.UpdatedAt,
		"started_at":       j.StartedAt,
		"finished_at":      j.FinishedAt,
	}
	return out
}

func auth(apiKey string) func(http.Handler) http.Handler {
	if apiKey == "" {
		return func(next http.Handler) http.Handler { return next }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-API-Key") != apiKey {
				util.WriteError(w, 401, "unauthorized")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Very small request-id: reuse existing header or create a uuid.
		id := r.Header.Get("X-Request-Id")
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r)
	})
}

func hasDiskSpace(path string, minFreeBytes uint64) bool {
	// Very small check: if path missing, check parent dir.
	p := path
	if p == "" {
		p = "/"
	}
	p = filepath.Clean(p)
	var st syscall.Statfs_t
	if err := syscall.Statfs(p, &st); err != nil {
		parent := filepath.Dir(p)
		if parent != p {
			return hasDiskSpace(parent, minFreeBytes)
		}
		return true
	}
	free := st.Bavail * uint64(st.Bsize)
	return free >= minFreeBytes
}

func validateURL(raw string, allowlistHosts []string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	switch u.Scheme {
	case "file":
		return nil
	case "http", "https":
		if len(allowlistHosts) == 0 {
			return nil
		}
		h := strings.ToLower(u.Hostname())
		for _, a := range allowlistHosts {
			if strings.ToLower(strings.TrimSpace(a)) == h {
				return nil
			}
		}
		return fmt.Errorf("host not allowed: %s", h)
	default:
		return fmt.Errorf("unsupported scheme: %s", u.Scheme)
	}
}
