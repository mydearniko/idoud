package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func isolateUploadCache(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	for _, key := range []string{"XDG_CACHE_HOME", "HOME", "LocalAppData"} {
		t.Setenv(key, dir)
	}
	path, err := uploadResumeStatePath()
	requireNoError(t, err, "cache path")
	rel, err := filepath.Rel(dir, path)
	if err != nil || !filepath.IsLocal(rel) {
		t.Fatal("could not isolate upload cache")
	}
}

func TestConfigureUploadResumeReusesKeyForSameFile(t *testing.T) {
	isolateUploadCache(t)
	filePath := filepath.Join(t.TempDir(), "large.bin")
	requireNoError(t, os.WriteFile(filePath, []byte("stable upload body"), 0o600), "write fixture: %v")

	info, err := os.Stat(filePath)
	requireNoError(t, err, "stat fixture: %v")

	src := &sourceFile{
		knownSize:   true,
		size:        info.Size(),
		uploadName:  "large.bin",
		displayName: filePath,
		input:       &uploadInput{initial: info},
	}

	first := options{serverURL: "https://idoud.cc", uploadKey: randomUploadKey()}
	resumeID, err := configureUploadResume(t.Context(), &first, src)
	requireNoError(t, err, "first configure: %v")

	if resumeID == "" || first.uploadKey == "" {
		t.Fatalf("resumeID=%q uploadKey=%q", resumeID, first.uploadKey)
	}

	second := options{serverURL: "https://idoud.cc", uploadKey: randomUploadKey()}
	secondID, err := configureUploadResume(t.Context(), &second, src)
	requireNoError(t, err, "second configure: %v")

	if secondID != resumeID || second.uploadKey != first.uploadKey {
		t.Fatalf("resume identity/key changed: first=%q/%q second=%q/%q", resumeID, first.uploadKey, secondID, second.uploadKey)
	}
	requireNoError(t, completeUploadResume(t.Context(), resumeID, first.uploadKey), "complete resume: %v")

	third := options{serverURL: "https://idoud.cc", uploadKey: randomUploadKey()}
	if _, err := configureUploadResume(t.Context(), &third, src); err != nil {
		t.Fatalf("third configure: %v", err)
	}
	fatalIf(t, third.uploadKey == first.uploadKey, "completed upload key was reused")
}

func TestConcurrentUploadResume(t *testing.T) {
	isolateUploadCache(t)
	ctx := t.Context()
	const count = 12
	type result struct {
		id, key string
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, count)
	for i := range count {
		go func() {
			<-start
			id := fmt.Sprint(i)
			key, err := refreshUploadResumeKey(ctx, id, "previous")
			results <- result{id, key, err}
		}()
	}
	close(start)
	want := make(map[string]string, count)
	for range count {
		r := <-results
		if r.err != nil {
			t.Error(r.err)
		}
		want[r.id] = r.key
	}
	// An older upload can finish after a retry has already changed its key.
	requireNoError(t, completeUploadResume(ctx, "0", "previous"), "late completion")
	path, err := uploadResumeStatePath()
	requireNoError(t, err, "cache path")
	state, err := loadUploadResumeState(path)
	requireNoError(t, err, "read cache")
	for id, key := range want {
		if key == "" || state.Records[id].UploadKey != key {
			t.Errorf("lost key for upload %s", id)
		}
	}
}

func TestUploadResumeCanceledOrUnreadable(t *testing.T) {
	isolateUploadCache(t)
	path, err := uploadResumeStatePath()
	requireNoError(t, err, "cache path")
	unlock, err := lockUploadResume(t.Context(), path)
	requireNoError(t, err, "lock")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = refreshUploadResumeKey(ctx, "1", "previous")
	unlock()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	const partial = `{"version":1,`
	requireNoError(t, os.WriteFile(path, []byte(partial), 0o600), "seed interrupted checkpoint")
	if _, err := refreshUploadResumeKey(t.Context(), "1", "previous"); err == nil {
		t.Fatal("accepted an incomplete checkpoint")
	}
	data, err := os.ReadFile(path)
	requireNoError(t, err, "read preserved checkpoint")
	if string(data) != partial {
		t.Fatal("overwrote the interrupted checkpoint")
	}
}
