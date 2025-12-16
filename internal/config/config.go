package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr          string
	DBDSN             string
	MaxConcurrentJobs int
	GPUSlotsPerGPU    int
	GPUSchedPolicy    string
	WorkDir           string
	TmpDir            string
	JobTimeout        time.Duration
	MaxRetries        int
	APIKey            string
	URLAllowlistHosts []string
	FFmpegPath        string
	FFprobePath       string
	NvidiaSMIPath     string
	DownloadMaxBytes  int64
	FileAllowedRoots  []string
}

func FromEnv() Config {
	return Config{
		HTTPAddr:          getenv("HTTP_ADDR", ":8080"),
		DBDSN:             getenv("DB_DSN", "postgres://postgres:postgres@localhost:5432/transcoder?sslmode=disable"),
		MaxConcurrentJobs: getenvInt("MAX_CONCURRENT_JOBS", 0),
		GPUSlotsPerGPU:    getenvInt("GPU_SLOTS_PER_GPU", 1),
		GPUSchedPolicy:    getenv("GPU_SCHED_POLICY", "least_loaded"),
		WorkDir:           getenv("WORK_DIR", "/var/lib/gpu-transcoder"),
		TmpDir:            getenv("TMP_DIR", "/tmp/gpu-transcoder"),
		JobTimeout:        getenvDuration("JOB_TIMEOUT", 8*time.Hour),
		MaxRetries:        getenvInt("MAX_RETRIES", 2),
		APIKey:            os.Getenv("API_KEY"),
		URLAllowlistHosts: getenvCSV("URL_ALLOWLIST_HOSTS", ""),
		FFmpegPath:        getenv("FFMPEG_PATH", "ffmpeg"),
		FFprobePath:       getenv("FFPROBE_PATH", "ffprobe"),
		NvidiaSMIPath:     getenv("NVIDIA_SMI_PATH", "nvidia-smi"),
		DownloadMaxBytes:  getenvInt64("DOWNLOAD_MAX_BYTES", 200<<30),
		FileAllowedRoots:  getenvCSV("FILE_ALLOWED_ROOTS", ""),
	}
}

func getenv(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getenvInt64(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func getenvDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func getenvCSV(key, def string) []string {
	v := os.Getenv(key)
	if v == "" {
		v = def
	}
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
