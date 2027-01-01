package cli

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCgroupCPUUsesEffectiveFractionalQuota(t *testing.T) {
	root := t.TempDir()
	write := func(name, value string) {
		t.Helper()
		path := filepath.Join(root, name)
		requireNoError(t, os.MkdirAll(filepath.Dir(path), 0700), "mkdir")
		requireNoError(t, os.WriteFile(path, []byte(value+"\n"), 0600), "write quota")
	}
	const membership = "0::/job/child\n"
	write("job/child/cpu.max", "max 100000")
	write("job/cpu.max", "50000 100000")
	write("cpu.max", "max 100000")
	if got := cgroupCPUQuota(root, membership); got != .5 {
		t.Fatalf("unlimited child missed parent limit: %v", got)
	}
	write("job/child/cpu.max", "5000 20000")
	if got := cgroupCPUQuota(root, membership); got != .25 {
		t.Fatalf("different periods: %v", got)
	}
	write("cpu,cpuacct/job/cpu.cfs_quota_us", "150000")
	write("cpu,cpuacct/job/cpu.cfs_period_us", "100000")
	write("cpu,cpuacct/job/child/cpu.cfs_quota_us", "-1")
	if got := cgroupCPUQuota(root, membership+"4:cpu,cpuacct:/job/child\n"); got != 1.5 {
		t.Fatalf("v1 CPU controller in hybrid hierarchy: %v", got)
	}
	for _, invalid := range []string{"max 10", "0 1", "1 0", "1 -1", "-1 2", "1", "1 2 3", "9999999999999999999999 1"} {
		write("job/cpu.max", invalid)
		if got := cgroupCPUQuota(root, "0::/job"); got != 0 {
			t.Fatalf("invalid or unlimited %q produced %v", invalid, got)
		}
	}
}

func TestCgroupMemoryKeepsMatchingUsageAndLimit(t *testing.T) {
	root := t.TempDir()
	write := func(name, value string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("job/child/memory.max", "max")
	write("job/child/memory.current", "50")
	write("job/memory.max", "1000")
	write("job/memory.current", "900")
	const membership = "0::/job/child\n"
	if got := cgroupMemory(root, membership); got.limit != 1000 || got.current != 900 {
		t.Fatalf("unlimited child, constrained parent: %+v", got)
	}
	write("job/child/memory.max", "80")
	if got := cgroupMemory(root, membership); got.limit != 80 || got.current != 50 {
		t.Fatalf("tighter child: %+v", got)
	}
	write("memory/memory.limit_in_bytes", "9223372036854771712")
	write("memory/memory.usage_in_bytes", "1000")
	write("memory/job/memory.limit_in_bytes", "2000")
	write("memory/job/memory.usage_in_bytes", "1200")
	if got := cgroupMemory(root, "2:cpu,memory:/job"); got.limit != 2000 || got.current != 1200 {
		t.Fatalf("v1 process controller: %+v", got)
	}
	if got := cgroupMemory(root, "2:memory:/"); got.limit != 0 {
		t.Fatalf("v1 unlimited root: %+v", got)
	}
}
