//go:build linux

package cli

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const cgroupRoot = "/sys/fs/cgroup"

func platformStreamMemoryAvailable() int64 {
	host := linuxMemAvailable()
	group := cgroupMemory(cgroupRoot, linuxCgroupMembership())
	if group.limit == 0 {
		return host
	}
	return minimumPositiveInt64(host, max(1, group.limit-group.current))
}

func linuxMemAvailable() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 || fields[0] != "MemAvailable:" {
			continue
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err == nil && kb > 0 {
			return kb * 1024
		}
	}
	return 0
}

func linuxCgroupMembership() string {
	data, _ := os.ReadFile("/proc/self/cgroup")
	return string(data)
}

func cgroupPaths(membership, controller string) (v1, v2 string) {
	for line := range strings.SplitSeq(membership, "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		if parts[0] == "0" && parts[1] == "" {
			v2 = parts[2]
		} else if containsCSVField(parts[1], controller) {
			v1 = parts[2]
		}
	}
	return v1, v2
}

func walkCgroup(base, relative string, visit func(string)) {
	base = filepath.Clean(base)
	for dir := filepath.Join(base, filepath.Clean("/"+relative)); ; dir = filepath.Dir(dir) {
		visit(dir)
		if dir == base {
			return
		}
	}
}

// Keep usage paired with its own limit. An unlimited child can still be
// constrained by its parent; pick the smallest remaining headroom.
func cgroupMemory(root, membership string) processMemory {
	v1, v2 := cgroupPaths(membership, "memory")
	var best processMemory
	inspect := func(base, relative, limitName, usageName string) {
		walkCgroup(base, relative, func(dir string) {
			limit, ok := readCgroupNumber(filepath.Join(dir, limitName))
			// v2 uses "max", v1 uses a page-rounded value close to MaxInt64.
			if ok && limit > 0 && limit < 1<<60 {
				used, ok := readCgroupNumber(filepath.Join(dir, usageName))
				if ok && (best.limit == 0 || limit-used < best.limit-best.current) {
					best = processMemory{current: used, limit: limit}
				}
			}
		})
	}
	if v1 == "" {
		inspect(root, v2, "memory.max", "memory.current")
	}
	if v1 != "" || v2 == "" {
		inspect(filepath.Join(root, "memory"), v1, "memory.limit_in_bytes", "memory.usage_in_bytes")
	}
	return best
}

func containsCSVField(raw, want string) bool {
	for _, field := range strings.Split(raw, ",") {
		if strings.TrimSpace(field) == want {
			return true
		}
	}
	return false
}

func readCgroupNumber(path string) (int64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	value, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	return value, err == nil && value >= 0
}
