package cli

import "sync/atomic"

const (
	archivePacking uint32 = iota
	archiveScanning
	archiveReading
)

// Only the ordered tar writer publishes progress. Background reads that
// finish early are not a bottleneck, and unused slots are not input bytes.
type archiveDiagnostics struct {
	stage     atomic.Uint32
	readBytes atomic.Int64
	entries   atomic.Int64
}

func (d *archiveDiagnostics) setStage(stage uint32) {
	if d != nil {
		d.stage.Store(stage)
	}
}
