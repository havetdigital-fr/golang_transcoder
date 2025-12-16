package metrics

import "github.com/prometheus/client_golang/prometheus"

type Metrics struct {
	JobsTotal         *prometheus.CounterVec
	FFmpegFailures    *prometheus.CounterVec
	JobDuration       *prometheus.HistogramVec
	QueueDepth        prometheus.Gauge
	GPUSlotsTotal     *prometheus.GaugeVec
	GPUSlotsInUse     *prometheus.GaugeVec
}

func New() *Metrics {
	m := &Metrics{
		JobsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobs_total",
			Help: "Total jobs by final status",
		}, []string{"status"}),
		FFmpegFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ffmpeg_failures_total",
			Help: "FFmpeg failures by reason",
		}, []string{"reason"}),
		JobDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "job_duration_seconds",
			Help:    "Job duration seconds",
			Buckets: prometheus.DefBuckets,
		}, []string{"preset", "status"}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_depth",
			Help: "Number of queued jobs",
		}),
		GPUSlotsTotal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gpu_slots_total",
			Help: "Total slots per GPU",
		}, []string{"gpu_id"}),
		GPUSlotsInUse: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gpu_slots_in_use",
			Help: "Slots in use per GPU",
		}, []string{"gpu_id"}),
	}

	prometheus.MustRegister(m.JobsTotal, m.FFmpegFailures, m.JobDuration, m.QueueDepth, m.GPUSlotsTotal, m.GPUSlotsInUse)
	return m
}
