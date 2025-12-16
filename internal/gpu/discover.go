package gpu

import (
	"bufio"
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

type GPU struct {
	ID       int
	UUID     string
	Name     string
	MemTotal int64 // bytes
}

func Discover(ctx context.Context, nvidiaSMIPath string) ([]GPU, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, nvidiaSMIPath,
		"--query-gpu=index,name,memory.total,uuid",
		"--format=csv,noheader",
	)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("nvidia-smi failed: %w", err)
	}

	var gpus []GPU
	s := bufio.NewScanner(strings.NewReader(string(out)))
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" {
			continue
		}
		parts := splitCSVLine(line)
		if len(parts) < 4 {
			continue
		}
		id, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil {
			continue
		}
		name := strings.TrimSpace(parts[1])
		memBytes := parseMiBToBytes(parts[2])
		uuid := strings.TrimSpace(parts[3])
		gpus = append(gpus, GPU{ID: id, Name: name, MemTotal: memBytes, UUID: uuid})
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return gpus, nil
}

func splitCSVLine(line string) []string {
	// nvidia-smi csv output is simple (no quoted commas) for these fields.
	parts := strings.Split(line, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func parseMiBToBytes(s string) int64 {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(s, "MiB")
	s = strings.TrimSpace(s)
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return v * 1024 * 1024
}
