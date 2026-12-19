//go:build !linux

package cli

import "os"

// Outside Linux rely on os.SameFile, size and mtime. Preserve the existing
// resume identity on systems without Linux's stat fields.
func inputVersion(os.FileInfo) [4]uint64 { return [4]uint64{} }
