package cli

import (
	"archive/tar"
	"context"
	"io/fs"
	"sync"
)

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

func writeTarPathsPrefetched(ctx context.Context, tarWriter *tar.Writer, plan *archivePlan, policy archivePrefetchPolicy) error {
	if ctx == nil {
		ctx = context.Background()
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
		walkErr = plan.walk(ctx, func(item archiveOrderedEntry) error {
			if item.regular != nil && item.header.Size <= policy.maxFileBytes {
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

	w := archiveWriter{tar: tarWriter, report: &plan.report, diagnostics: plan.diagnostics}
	plan.diagnostics.setStage(archiveScanning)
	for entry := range q.entries {
		if err := w.write(ctx, entry); err != nil {
			return err
		}
		if entry.slot != nil {
			q.free <- entry.slot
		}
		plan.diagnostics.setStage(archiveScanning)
	}
	plan.diagnostics.setStage(archivePacking)
	return w.result(ctx, walkErr)
}
