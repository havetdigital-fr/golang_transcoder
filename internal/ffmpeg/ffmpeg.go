package ffmpeg

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type BuildRequest struct {
	FFmpegPath string
	Preset     string
	InputPath  string
	OutputPath string
	Is10Bit    bool
}

func Build(r BuildRequest) *exec.Cmd {
	ff := r.FFmpegPath
	if ff == "" {
		ff = "ffmpeg"
	}

	preset := r.Preset
	if preset == "" {
		preset = "4k_hevc_nvenc"
	}

	args := []string{"-hide_banner", "-y"}

	switch preset {
	case "4k_hevc_nvenc":
		args = append(args,
			"-hwaccel", "cuda",
			"-i", r.InputPath,
			"-vf", "scale_cuda=3840:2160",
			"-c:v", "hevc_nvenc",
			"-preset", "p5",
			"-b:v", "15M", "-maxrate", "18M", "-bufsize", "30M",
		)
		if r.Is10Bit {
			args = append(args, "-profile:v", "main10", "-pix_fmt", "p010le")
		} else {
			args = append(args, "-pix_fmt", "yuv420p")
		}
		args = append(args,
			"-c:a", "aac", "-b:a", "192k",
			"-movflags", "+faststart",
			r.OutputPath,
		)
	default:
		// fallback: try to run with the default preset.
		args = append(args,
			"-hwaccel", "cuda",
			"-i", r.InputPath,
			"-vf", "scale_cuda=3840:2160",
			"-c:v", "hevc_nvenc",
			"-preset", "p5",
			"-b:v", "15M", "-maxrate", "18M", "-bufsize", "30M",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac", "-b:a", "192k",
			"-movflags", "+faststart",
			r.OutputPath,
		)
	}

	return exec.Command(ff, args...)
}

var reTime = regexp.MustCompile(`time=([0-9:.]+)`) // e.g. 00:01:02.34

func Run(ctx context.Context, cmd *exec.Cmd, onProgress func(seconds float64)) error {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	scan := bufio.NewScanner(stderr)
	scan.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	for scan.Scan() {
		line := scan.Text()
		if m := reTime.FindStringSubmatch(line); len(m) == 2 {
			if secs, ok := parseFFmpegTime(m[1]); ok && onProgress != nil {
				onProgress(secs)
			}
		}
		select {
		case <-ctx.Done():
			terminateProcessGroup(cmd, done, 10*time.Second)
			return context.Canceled
		default:
		}
	}
	if err := scan.Err(); err != nil {
		terminateProcessGroup(cmd, done, 2*time.Second)
		return err
	}

	err = <-done
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return err
}

func terminateProcessGroup(cmd *exec.Cmd, done <-chan error, grace time.Duration) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	_ = syscall.Kill(-pid, syscall.SIGTERM)
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		<-done
		return
	}
}

func parseFFmpegTime(s string) (float64, bool) {
	// format HH:MM:SS.xx
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return 0, false
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, false
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, false
	}
	sec, err := strconv.ParseFloat(parts[2], 64)
	if err != nil {
		return 0, false
	}
	return float64(h*3600+m*60) + sec, true
}

type ProbeInfo struct {
	Is10Bit bool
}

func Probe(ctx context.Context, ffprobePath, input string) (ProbeInfo, error) {
	p := ffprobePath
	if p == "" {
		p = "ffprobe"
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, p,
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "stream=pix_fmt",
		"-of", "default=nokey=1:noprint_wrappers=1",
		input,
	)
	out, err := cmd.Output()
	if err != nil {
		return ProbeInfo{}, fmt.Errorf("ffprobe failed: %w", err)
	}
	pix := strings.TrimSpace(string(out))
	// crude: p010/p016 implies 10/16-bit.
	is10 := strings.Contains(pix, "p010") || strings.Contains(pix, "p016")
	return ProbeInfo{Is10Bit: is10}, nil
}
