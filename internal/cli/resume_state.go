package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const uploadResumeStateVersion = 1
const uploadResumeStateLimit = 128

type uploadResumeRecord struct {
	UploadKey string `json:"uploadKey"`
	UpdatedAt int64  `json:"updatedAt"`
}

type uploadResumeState struct {
	Version int                           `json:"version"`
	Records map[string]uploadResumeRecord `json:"records"`
}

func uploadResumeStatePath() (string, error) {
	base, err := os.UserCacheDir()
	if err != nil || strings.TrimSpace(base) == "" {
		return "", fmt.Errorf("resolve resume state directory: %w", err)
	}
	return filepath.Join(base, "idoud", "upload-resume.json"), nil
}

func uploadResumeIdentity(opts options, src *sourceFile) (string, error) {
	if src == nil || src.input == nil || src.fromStdin || !src.knownSize || strings.TrimSpace(src.displayName) == "" {
		return "", nil
	}
	absPath, err := filepath.Abs(src.displayName)
	if err != nil {
		return "", err
	}
	passwordSum := sha256.Sum256([]byte(opts.password))
	parts := []string{
		strings.TrimSpace(opts.serverURL),
		filepath.Clean(absPath),
		src.uploadName,
		strconv.FormatInt(src.size, 10),
		strconv.FormatInt(src.input.initial.ModTime().UnixNano(), 10),
		strconv.FormatInt(opts.downloadLimit, 10),
		hex.EncodeToString(passwordSum[:]),
	}
	if version := inputVersion(src.input.initial); version != [4]uint64{} {
		parts = append(parts, fmt.Sprint(version))
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:]), nil
}

func loadUploadResumeState(path string) (uploadResumeState, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return uploadResumeState{Version: uploadResumeStateVersion, Records: make(map[string]uploadResumeRecord)}, nil
	}
	if err != nil {
		return uploadResumeState{}, err
	}
	var state uploadResumeState
	if json.Unmarshal(data, &state) != nil || state.Version != uploadResumeStateVersion || state.Records == nil {
		return uploadResumeState{}, fmt.Errorf("invalid upload resume state in %s; file left unchanged", path)
	}
	return state, nil
}

func saveUploadResumeState(path string, state uploadResumeState) error {
	if state.Records == nil {
		state.Records = make(map[string]uploadResumeRecord)
	}
	if len(state.Records) > uploadResumeStateLimit {
		type pair struct {
			id string
			at int64
		}
		ordered := make([]pair, 0, len(state.Records))
		for id, rec := range state.Records {
			ordered = append(ordered, pair{id: id, at: rec.UpdatedAt})
		}
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].at < ordered[j].at })
		for len(state.Records) > uploadResumeStateLimit {
			delete(state.Records, ordered[0].id)
			ordered = ordered[1:]
		}
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return writeResumeCheckpoint(path, func() []byte { return data })
}

// Serialize the read-modify-rename, not the transfer. Use a separate lock
// file because each checkpoint replaces the previous inode.
func lockUploadResume(ctx context.Context, path string) (func(), error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for delay := time.Millisecond; ; delay = min(delay*2, 16*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("lock upload resume state: %w", err)
		}
		unlock, err := lockDownloadOutput(path + ".lock")
		if err == nil {
			return unlock, nil
		}
		// On Unix the prior owner may unlink between create and open.
		if !errors.Is(err, errDownloadBusy) && !os.IsNotExist(err) {
			return nil, fmt.Errorf("lock upload resume state: %w", err)
		}
		if err := sleepContext(ctx, delay); err != nil {
			return nil, fmt.Errorf("lock upload resume state: %w", err)
		}
	}
}

func updateUploadResume(ctx context.Context, change func(map[string]uploadResumeRecord) bool) error {
	path, err := uploadResumeStatePath()
	if err != nil {
		return err
	}
	unlock, err := lockUploadResume(ctx, path)
	if err != nil {
		return err
	}
	defer unlock()
	state, err := loadUploadResumeState(path)
	if err != nil {
		return err
	}
	if !change(state.Records) {
		return nil
	}
	return saveUploadResumeState(path, state)
}

func configureUploadResume(ctx context.Context, opts *options, src *sourceFile) (string, error) {
	if opts == nil || src == nil || opts.speedtest || opts.uploadKeyExplicit {
		return "", nil
	}
	id, err := uploadResumeIdentity(*opts, src)
	if err != nil || id == "" {
		return "", err
	}
	var rec uploadResumeRecord
	err = updateUploadResume(ctx, func(records map[string]uploadResumeRecord) bool {
		rec = records[id]
		if strings.TrimSpace(rec.UploadKey) == "" {
			rec.UploadKey = randomUploadKey()
		}
		rec.UpdatedAt = time.Now().Unix()
		if records[id] == rec {
			return false
		}
		records[id] = rec
		return true
	})
	if err != nil {
		return "", fmt.Errorf("save upload resume state: %w", err)
	}
	opts.uploadKey = rec.UploadKey
	return id, nil
}

func completeUploadResume(ctx context.Context, id, key string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	return updateUploadResume(ctx, func(records map[string]uploadResumeRecord) bool {
		if records[id].UploadKey != key {
			return false
		}
		delete(records, id)
		return true
	})
}

func refreshUploadResumeKey(ctx context.Context, id, expectedKey string) (string, error) {
	id = strings.TrimSpace(id)
	expectedKey = strings.TrimSpace(expectedKey)
	if id == "" {
		return "", errors.New("missing upload resume identity")
	}
	var nextKey string
	err := updateUploadResume(ctx, func(records map[string]uploadResumeRecord) bool {
		if current := strings.TrimSpace(records[id].UploadKey); current != "" && current != expectedKey {
			nextKey = current
			return false
		}
		for nextKey == "" || nextKey == expectedKey {
			nextKey = randomUploadKey()
		}
		records[id] = uploadResumeRecord{UploadKey: nextKey, UpdatedAt: time.Now().Unix()}
		return true
	})
	if err != nil {
		return "", fmt.Errorf("save refreshed upload resume state: %w", err)
	}
	return nextKey, nil
}
