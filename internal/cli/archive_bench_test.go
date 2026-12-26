package cli

import (
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkArchivePack includes traversal, TAR and LZ4, not fixture creation
// or network I/O. Throughput is measured in uncompressed input bytes.
func BenchmarkArchivePack(b *testing.B) {
	for _, tc := range []struct {
		name        string
		count, size int
	}{
		{"small", 2048, 4096},
		{"medium", 256, 256 << 10},
		{"large", 1, 64 << 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			rng := rand.NewChaCha8([32]byte{42})
			buf := make([]byte, tc.size)
			for i := range tc.count {
				rng.Read(buf)
				if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%04d", i)), buf, 0600); err != nil {
					b.Fatal(err)
				}
			}
			plan := &archivePlan{paths: []archivePathSpec{{absPath: dir, rootName: "fixture"}}}
			b.SetBytes(int64(tc.count * tc.size))
			b.ReportAllocs()
			for b.Loop() {
				if err := writeTarLZ4Paths(b.Context(), io.Discard, plan); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
