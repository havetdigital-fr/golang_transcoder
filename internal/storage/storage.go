package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type InputConfig struct {
	JobID            string
	InputURL         string
	TmpDir           string
	DownloadMaxBytes int64
	FileAllowedRoots []string
}

type OutputConfig struct {
	JobID            string
	OutputURL        string
	WorkDir          string
	FileAllowedRoots []string
}

func ResolveInput(ctx context.Context, cfg InputConfig) (path string, cleanup func(), err error) {
	u, err := url.Parse(cfg.InputURL)
	if err != nil {
		return "", func() {}, err
	}
	switch u.Scheme {
	case "file":
		p := filepath.Clean(u.Path)
		if !isAllowedPath(p, cfg.FileAllowedRoots) {
			return "", func() {}, fmt.Errorf("file path not allowed")
		}
		return p, func() {}, nil
	case "http", "https":
		in := filepath.Join(cfg.TmpDir, "input")
		if err := download(ctx, cfg.InputURL, in, cfg.DownloadMaxBytes); err != nil {
			return "", func() {}, err
		}
		return in, func() { _ = os.Remove(in) }, nil
	default:
		return "", func() {}, fmt.Errorf("unsupported input scheme: %s", u.Scheme)
	}
}

func PrepareOutput(ctx context.Context, cfg OutputConfig) (path string, finalize func(success bool) error, err error) {
	u, err := url.Parse(cfg.OutputURL)
	if err != nil {
		return "", func(bool) error { return nil }, err
	}
	switch u.Scheme {
	case "file":
		p := filepath.Clean(u.Path)
		if !isAllowedPath(p, cfg.FileAllowedRoots) {
			return "", func(bool) error { return nil }, fmt.Errorf("file path not allowed")
		}
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		return p, func(bool) error { return nil }, nil
	case "http", "https":
		out := filepath.Join(cfg.WorkDir, "output.mp4")
		_ = os.MkdirAll(cfg.WorkDir, 0o755)
		finalize = func(success bool) error {
			if !success {
				return nil
			}
			return uploadPUT(ctx, cfg.OutputURL, out)
		}
		return out, finalize, nil
	default:
		return "", func(bool) error { return nil }, fmt.Errorf("unsupported output scheme: %s", u.Scheme)
	}
}

func download(ctx context.Context, rawURL, dest string, maxBytes int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	cli := &http.Client{Timeout: 0}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("download http %d", resp.StatusCode)
	}

	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer f.Close()

	lr := &io.LimitedReader{R: resp.Body, N: maxBytes + 1}
	_, err = io.Copy(f, lr)
	if err != nil {
		return err
	}
	if lr.N <= 0 {
		return fmt.Errorf("download exceeds max size")
	}
	return nil
}

func uploadPUT(ctx context.Context, rawURL, src string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, rawURL, f)
	if err != nil {
		return err
	}
	stat, _ := f.Stat()
	if stat != nil {
		req.ContentLength = stat.Size()
	}

	cli := &http.Client{Timeout: 0}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("upload http %d", resp.StatusCode)
	}
	return nil
}

func isAllowedPath(path string, roots []string) bool {
	if len(roots) == 0 {
		return true
	}
	p := filepath.Clean(path)
	for _, r := range roots {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		r = filepath.Clean(r)
		if p == r || strings.HasPrefix(p, r+string(os.PathSeparator)) {
			return true
		}
	}
	return false
}

var errTimeout = errors.New("timeout")

func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}
