package scheduler

import (
	"log/slog"
	"strings"
	"testing"

	"gpu-transcoder/internal/db"
	"gpu-transcoder/internal/gpu"
	"gpu-transcoder/internal/metrics"

	"github.com/prometheus/client_golang/prometheus"
)

func TestValidateURL(t *testing.T) {
	ok := []string{
		"file:///tmp/in.mkv",
		"http://example.com/in.mkv",
		"https://example.com/in.mkv",
	}
	for _, u := range ok {
		if err := ValidateURL(u); err != nil {
			t.Fatalf("expected ok for %q: %v", u, err)
		}
	}
	if err := ValidateURL("ftp://example.com/x"); err == nil {
		t.Fatalf("expected error for ftp")
	}
}

func TestTryAcquireGPU_RequireMissing(t *testing.T) {
	s := newTestScheduler()
	_, _, ok, reason := s.tryAcquireGPU(db.Job{GPUAffinity: db.GPUAffinity{RequireGPUIds: []int{99}}})
	if ok || reason != "no_required_gpus" {
		t.Fatalf("expected no_required_gpus, got ok=%v reason=%q", ok, reason)
	}
}

func TestTryAcquireGPU_PreferRespected(t *testing.T) {
	s := newTestScheduler()
	gpuID, release, ok, reason := s.tryAcquireGPU(db.Job{GPUAffinity: db.GPUAffinity{PreferGPUIds: []int{1}}})
	if !ok || reason != "" {
		t.Fatalf("expected ok, got ok=%v reason=%q", ok, reason)
	}
	defer release()
	if gpuID != 1 {
		t.Fatalf("expected gpu 1, got %d", gpuID)
	}
}

func TestDispatchQueryHasSkipLocked(t *testing.T) {
	if !strings.Contains(dispatchSelectSQL, "FOR UPDATE SKIP LOCKED") {
		t.Fatalf("dispatcher query must contain FOR UPDATE SKIP LOCKED")
	}
}

func newTestScheduler() *Scheduler {
	m := &metrics.Metrics{
		JobsTotal:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "t_jobs_total"}, []string{"status"}),
		FFmpegFailures: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "t_ffmpeg_failures_total"}, []string{"reason"}),
		JobDuration:    prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "t_job_duration_seconds"}, []string{"preset", "status"}),
		QueueDepth:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "t_queue_depth"}),
		GPUSlotsTotal:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "t_gpu_slots_total"}, []string{"gpu_id"}),
		GPUSlotsInUse:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "t_gpu_slots_in_use"}, []string{"gpu_id"}),
	}
	return New(Config{
		Logger:         slog.Default(),
		DB:             nil,
		Metrics:        m,
		GPUs:           []gpu.GPU{{ID: 0, UUID: "u0", Name: "g0"}, {ID: 1, UUID: "u1", Name: "g1"}},
		GPUSlotsPerGPU: 1,
		MaxConcurrent:  2,
		Policy:         "least_loaded",
	})
}
