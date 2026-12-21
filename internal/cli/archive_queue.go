package cli

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// Only the ordered writer returns slots, after TAR has consumed their data.
// A slow upload therefore bounds both queued and active reads together.
type archiveSlot struct {
	data  []byte
	ready chan error
	file  *os.File // positioned after data when the file extends past the prefix
}

type archiveOrderedEntry struct {
	filePath string
	header   *tar.Header
	regular  fs.FileInfo
	slot     *archiveSlot
}

type archiveQueue struct {
	free    chan *archiveSlot
	jobs    chan archiveOrderedEntry
	entries chan archiveOrderedEntry
}

func writeTarPathsPrefetched(ctx context.Context, tarWriter *tar.Writer, paths []archivePathSpec, policy archivePrefetchPolicy) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(paths) == 0 {
		return errMissingInput
	}
	ctx, cancel := context.WithCancel(ctx)
	q := archiveQueue{
		free:    make(chan *archiveSlot, policy.workers),
		jobs:    make(chan archiveOrderedEntry, policy.workers),
		entries: make(chan archiveOrderedEntry, policy.workers*4),
	}
	var wg sync.WaitGroup
	slots := make([]archiveSlot, policy.workers)
	for i := range slots {
		slots[i].ready = make(chan error, 1)
		q.free <- &slots[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range q.jobs {
				if ctx.Err() != nil {
					return
				}
				// One result per slot, buffered so cancellation never strands a reader.
				job.slot.ready <- job.slot.read(job.filePath, job.regular, policy.maxFileBytes)
			}
		}()
	}
	var walkErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		walkErr = q.walk(ctx, paths, policy.maxFileBytes)
		close(q.jobs)
		close(q.entries)
	}()
	defer func() {
		cancel()
		wg.Wait()
		// A failed writer may leave open files in queued or unfinished slots.
		for i := range slots {
			if file := slots[i].file; file != nil {
				_ = file.Close()
			}
		}
	}()

	var copyBuffer []byte
	for entry := range q.entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := tarWriter.WriteHeader(entry.header); err != nil {
			return fmt.Errorf("write tar header for %q: %w", entry.filePath, err)
		}
		if entry.regular == nil {
			continue
		}
		if entry.slot == nil {
			if copyBuffer == nil {
				copyBuffer = make([]byte, archiveCopyBufferSize)
			}
			if err := writeArchiveFileDirect(ctx, tarWriter, entry.filePath, entry.regular, copyBuffer); err != nil {
				return err
			}
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-entry.slot.ready:
			if err != nil {
				return err
			}
		}
		if _, err := tarWriter.Write(entry.slot.data); err != nil {
			return fmt.Errorf("write prefetched %q while archiving: %w", entry.filePath, err)
		}
		if file := entry.slot.file; file != nil {
			entry.slot.file = nil
			remaining := entry.regular.Size() - int64(len(entry.slot.data))
			if err := writeArchiveRest(ctx, tarWriter, file, entry.regular, remaining, entry.slot.data); err != nil {
				return err
			}
		}
		q.free <- entry.slot
	}
	return walkErr
}

func (q *archiveQueue) walk(ctx context.Context, paths []archivePathSpec, maxFileBytes int64) error {
	for _, spec := range paths {
		err := filepath.WalkDir(spec.absPath, func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return fmt.Errorf("walk %q: %w", name, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			header, regular, err := buildArchiveHeader(spec, name, entry)
			if err != nil || header == nil {
				return err
			}
			item := archiveOrderedEntry{filePath: name, header: header, regular: regular}
			if regular != nil && header.Size >= 0 && header.Size <= maxFileBytes {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case item.slot = <-q.free:
				}
				// Every queued job owns a slot, so this channel always has room.
				q.jobs <- item
			}
			select {
			case q.entries <- item:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *archiveSlot) read(name string, expected fs.FileInfo, limit int64) error {
	file, err := openArchiveFile(name, expected)
	if err != nil {
		return err
	}
	limit = min(limit, archiveCopyBufferSize)
	size := min(expected.Size(), limit)
	if capacity := int64(cap(s.data)); capacity < size {
		s.data = make([]byte, size, min(limit, max(size, 2*capacity)))
	} else {
		s.data = s.data[:size]
	}
	_, readErr := io.ReadFull(file, s.data)
	if readErr == nil && size < expected.Size() {
		s.file = file
		return nil
	}
	return finishArchiveFile(file, expected, readErr)
}
