//go:build !linux || android

package cli

import "os"

func startDownloadWriteback(*os.File, int64, int64) error { return nil }
