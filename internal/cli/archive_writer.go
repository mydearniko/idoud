package cli

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"
)

// Both direct and queued reads stage the first buffer before committing a
// header. Only the ordered writer returns slots after consuming their data.
type archiveSlot struct {
	data    []byte
	ready   chan error
	file    *os.File // still open only when there is a tail to stream
	info    fs.FileInfo
	warning error
}

func (s *archiveSlot) read(name string, expected fs.FileInfo, limit int64) error {
	file, err := os.OpenFile(name, archiveReadFlags, 0)
	if err != nil {
		return err
	}
	info, err := file.Stat()
	if err == nil && !sameArchiveFile(expected, info) {
		err = errArchiveReplaced
	}
	if err == nil && info.Size() < 0 {
		err = fmt.Errorf("invalid file size %d", info.Size())
	}
	if err != nil {
		_ = file.Close()
		return err
	}
	s.file, s.info, s.warning = file, info, nil
	if expected.Size() != info.Size() || !expected.ModTime().Equal(info.ModTime()) {
		s.warning = errArchiveChanged
	}

	// Freeze the length at open: never chase a growing log or use bytes left
	// over from a previous occupant of this slot.
	limit = min(limit, archiveCopyBufferSize)
	size := min(info.Size(), limit)
	if capacity := int64(cap(s.data)); capacity < size {
		s.data = make([]byte, size, min(limit, max(size, 2*capacity)))
	} else {
		s.data = s.data[:size]
	}
	n, err := io.ReadFull(file, s.data)
	if err != nil {
		s.close()
		if n == 0 && err != io.EOF {
			return err
		}
		s.data = s.data[:n]
		s.warning = err
	} else if size == info.Size() {
		s.finish()
	}
	return nil
}

func (s *archiveSlot) close() {
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			s.warning = err
		}
		s.file = nil
	}
}

func (s *archiveSlot) finish() {
	info, err := os.Lstat(s.file.Name())
	switch {
	case err != nil:
		s.warning = err
	case !sameArchiveFile(s.info, info):
		s.warning = errArchiveReplaced
	case info.Size() != s.info.Size() || !info.ModTime().Equal(s.info.ModTime()):
		s.warning = errArchiveChanged
	}
	s.close()
}

type archiveWriter struct {
	tar         *tar.Writer
	report      *archiveReport
	direct      archiveSlot
	diagnostics *archiveDiagnostics
	wrote       bool
}

func (w *archiveWriter) result(ctx context.Context, err error) error {
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !w.wrote {
		return w.report.emptyError()
	}
	return nil
}

func (w *archiveWriter) write(ctx context.Context, entry archiveOrderedEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.diagnostics.setStage(archivePacking)
	name, header, slot := entry.filePath, entry.header, entry.slot
	if entry.regular != nil {
		var err error
		w.diagnostics.setStage(archiveReading)
		if slot == nil {
			slot = &w.direct
			err = slot.read(name, entry.regular, archiveCopyBufferSize)
		} else {
			select {
			case <-ctx.Done():
				w.diagnostics.setStage(archivePacking)
				return ctx.Err()
			case err = <-slot.ready:
			}
		}
		w.diagnostics.setStage(archivePacking)
		if err != nil {
			w.report.skipped.add(name, err)
			return nil
		}
		header.ModTime = slot.info.ModTime().Truncate(time.Second)
		header.Size = int64(len(slot.data))
		if slot.file != nil {
			defer slot.close()
			header.Size = slot.info.Size()
		}
	}

	if err := w.tar.WriteHeader(header); err != nil {
		// An unencodable header leaves the writer usable. An output failure
		// or an incomplete preceding entry also fails Flush and is fatal.
		if w.tar.Flush() != nil {
			return fmt.Errorf("write tar header for %q: %w", name, err)
		}
		w.report.skipped.add(name, err)
		return nil
	}
	w.wrote = true
	if d := w.diagnostics; d != nil {
		d.entries.Add(1)
		if slot != nil {
			d.readBytes.Add(int64(len(slot.data)))
		}
	}
	if slot == nil {
		return nil
	}
	if _, err := w.tar.Write(slot.data); err != nil {
		return fmt.Errorf("write tar data for %q: %w", name, err)
	}
	if header.Size < slot.info.Size() {
		w.report.partial.add(name, fmt.Errorf("saved %d of %d bytes: %w", header.Size, slot.info.Size(), slot.warning))
		return nil
	}
	if slot.file != nil {
		missing, readErr, writeErr := w.writeTail(ctx, slot)
		if writeErr != nil {
			return fmt.Errorf("write tar data for %q: %w", name, writeErr)
		}
		if readErr != nil {
			w.report.partial.add(name, fmt.Errorf("zero-filled %d of %d bytes: %w", missing, header.Size, readErr))
			return nil
		}
		slot.finish()
	}
	if slot.warning != nil {
		w.report.changed.add(name, slot.warning)
	}
	return nil
}

// A streamed tar header cannot be revised. Preserve the bytes read and
// zero-fill only the missing tail. Never recover from a destination error.
func (w *archiveWriter) writeTail(ctx context.Context, slot *archiveSlot) (missing int64, readErr, writeErr error) {
	remaining := slot.info.Size() - int64(len(slot.data))
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		chunk := slot.data[:min(remaining, int64(len(slot.data)))]
		if readErr == nil {
			var n int
			w.diagnostics.setStage(archiveReading)
			n, readErr = io.ReadFull(slot.file, chunk)
			w.diagnostics.setStage(archivePacking)
			if w.diagnostics != nil {
				w.diagnostics.readBytes.Add(int64(n))
			}
			if readErr != nil {
				missing = remaining - int64(n)
				clear(chunk[n:])
			}
		} else {
			clear(chunk)
		}
		if _, err := w.tar.Write(chunk); err != nil {
			return 0, nil, err
		}
		remaining -= int64(len(chunk))
	}
	return missing, readErr, nil
}
