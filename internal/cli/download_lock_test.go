package cli

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mydearniko/idoud/internal/protocol"
)

func TestDownloadBusyDestinationPreservesCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	part := path + ".idoud.part"
	lock := path + ".idoud.lock"
	files := map[string]string{path: "previous", part: "in progress", part + ".json": `{"version":1,"fileId":"first"}`}
	for name, data := range files {
		requireNoError(t, os.WriteFile(name, []byte(data), 0600), "seed file")
	}
	d := downloader{}
	plan := protocol.DownloadPlan{FileID: "second", FileName: "empty"}
	func() {
		unlock, err := lockDownloadOutput(lock)
		requireNoError(t, err, "hold first download")
		defer unlock()
		err = d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path})
		if !errors.Is(err, errDownloadBusy) || !permanentDownloadError(err) {
			t.Fatalf("second download must stop immediately: %v", err)
		}
		for name, data := range files {
			got, err := os.ReadFile(name)
			if err != nil || string(got) != data {
				t.Fatalf("%s modified: %q, %v", name, got, err)
			}
		}
	}()
	requireNoError(t, d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path}), "reuse destination")
	if info, err := os.Stat(path); err != nil || info.Size() != 0 {
		t.Fatalf("empty file not published: %v", err)
	}
	if _, err := os.Lstat(lock); !os.IsNotExist(err) {
		t.Fatalf("lock remained after success: %v", err)
	}
}

func TestDownloadLockPathOccupied(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	lock := path + ".idoud.lock"
	requireNoError(t, os.WriteFile(lock, []byte("user file"), 0600), "seed file")
	if err := (&downloader{}).downloadPlanToFile(t.Context(), protocol.DownloadPlan{}, &downloadDestination{path: path}); err == nil {
		t.Fatal("download used unrelated lock file")
	}
	got, err := os.ReadFile(lock)
	if err != nil || string(got) != "user file" {
		t.Fatalf("unrelated file modified: %q, %v", got, err)
	}
}
