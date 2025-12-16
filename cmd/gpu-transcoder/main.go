package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gpu-transcoder/internal/api"
	"gpu-transcoder/internal/config"
	"gpu-transcoder/internal/db"
	"gpu-transcoder/internal/gpu"
	"gpu-transcoder/internal/metrics"
	"gpu-transcoder/internal/scheduler"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.FromEnv()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, cfg.DBDSN)
	if err != nil {
		logger.Error("db open failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	m := metrics.New()

	gpus, err := gpu.Discover(ctx, cfg.NvidiaSMIPath)
	if err != nil {
		logger.Error("gpu discovery failed", "err", err)
		os.Exit(1)
	}
	if len(gpus) == 0 {
		logger.Error("no GPUs discovered")
		os.Exit(1)
	}

	sched := scheduler.New(scheduler.Config{
		Logger:           logger,
		DB:               pool,
		Metrics:          m,
		GPUs:             gpus,
		GPUSlotsPerGPU:   cfg.GPUSlotsPerGPU,
		MaxConcurrent:    cfg.MaxConcurrentJobs,
		Policy:           cfg.GPUSchedPolicy,
		JobTimeout:       cfg.JobTimeout,
		MaxRetries:       cfg.MaxRetries,
		WorkDir:          cfg.WorkDir,
		TmpDir:           cfg.TmpDir,
		FFmpegPath:       cfg.FFmpegPath,
		FFprobePath:      cfg.FFprobePath,
		DownloadMaxBytes: cfg.DownloadMaxBytes,
		FileAllowedRoots: cfg.FileAllowedRoots,
	})

	go sched.Run(ctx)

	h := api.New(api.Config{
		Logger: logger,
		DB:     pool,
		Sched:  sched,
		M:      m,
		APIKey: cfg.APIKey,
		URLAllowlistHosts: cfg.URLAllowlistHosts,
		FFmpegPath:  cfg.FFmpegPath,
		NvidiaSMIPath: cfg.NvidiaSMIPath,
		WorkDir: cfg.WorkDir,
	})

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("http server listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	_ = db.CloseWithTimeout(pool, 5*time.Second)
}
