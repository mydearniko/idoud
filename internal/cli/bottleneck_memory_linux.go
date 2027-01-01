package cli

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func processResourceLimits() (processMemory, float64) {
	membership := linuxCgroupMembership()
	m := cgroupMemory(cgroupRoot, membership)
	if m.limit > 0 {
		if data, err := os.ReadFile("/proc/self/statm"); err == nil {
			if fields := strings.Fields(string(data)); len(fields) >= 2 {
				pages, _ := strconv.ParseInt(fields[1], 10, 64)
				m.rss = pages * int64(os.Getpagesize())
			}
		}
	}
	return m, cgroupCPUQuota(cgroupRoot, membership)
}

// Quotas are CPU time per period, not integer core counts. Even if Go
// allows multiple threads, a parent group may allow only half a CPU.
func cgroupCPUQuota(root, membership string) float64 {
	v1, v2 := cgroupPaths(membership, "cpu")
	var limit float64
	consider := func(quota, period int64) {
		if quota > 0 && period > 0 {
			cores := float64(quota) / float64(period)
			if limit == 0 || cores < limit {
				limit = cores
			}
		}
	}
	if v1 == "" {
		walkCgroup(root, v2, func(dir string) {
			data, err := os.ReadFile(filepath.Join(dir, "cpu.max"))
			if err != nil {
				return
			}
			fields := strings.Fields(string(data))
			if len(fields) != 2 || fields[0] == "max" {
				return
			}
			quota, qerr := strconv.ParseInt(fields[0], 10, 64)
			period, perr := strconv.ParseInt(fields[1], 10, 64)
			if qerr == nil && perr == nil {
				consider(quota, period)
			}
		})
		return limit
	}
	base := filepath.Join(root, "cpu")
	if _, err := os.Stat(base); os.IsNotExist(err) {
		base = filepath.Join(root, "cpu,cpuacct")
	}
	walkCgroup(base, v1, func(dir string) {
		quota, ok := readCgroupNumber(filepath.Join(dir, "cpu.cfs_quota_us"))
		if ok && quota > 0 {
			period, ok := readCgroupNumber(filepath.Join(dir, "cpu.cfs_period_us"))
			if ok {
				consider(quota, period)
			}
		}
	})
	return limit
}
