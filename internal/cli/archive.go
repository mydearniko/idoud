package cli

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/pierrec/lz4/v4"
)

const (
	archiveCopyBufferSize       = 1024 * 1024
	archiveCleanupGrace         = 250 * time.Millisecond
	archiveMinSlotBytes         = int64(64 * 1024)
	archivePrefetchMaxFileBytes = int64(32 * 1024 * 1024)
	archivePrefetchMaxBytes     = int64(256 * 1024 * 1024)
	multiArchiveUploadName      = "archive.tar.lz4"
)

type archivePlan struct {
	paths       []archivePathSpec
	report      archiveReport
	diagnostics *archiveDiagnostics
}

type archivePathSpec struct {
	inputPath string
	absPath   string
	rootName  string
	initial   fs.FileInfo
}

func openArchiveSources(ctx context.Context, sourcePaths []string, opts options) (*sourceFile, func(), error) {
	progress := transferProgressEnabled(opts)
	if progress {
		stop := watchSourcePreparation(opts)
		defer stop()
	}
	expandedPaths := expandArchivePathPatterns(ctx, sourcePaths, runtime.GOOS == "windows")
	plan, err := prepareArchivePaths(ctx, expandedPaths)
	if err != nil {
		return nil, nil, err
	}

	uploadName := opts.nameOverride
	if strings.TrimSpace(uploadName) == "" {
		if len(expandedPaths) == 1 {
			uploadName = sanitizeFilename(plan.paths[0].rootName) + ".tar.lz4"
		} else {
			uploadName = multiArchiveUploadName
		}
	} else {
		uploadName = sanitizeFilename(uploadName)
		if !filenameHasExtension(uploadName) {
			uploadName = appendDetectedExtension(uploadName, ".tar.lz4")
		}
	}
	uploadName = sanitizeFilename(uploadName)

	uploadURLs, uploadParsed, err := buildUploadTargets(opts, uploadName)
	if err != nil {
		return nil, nil, err
	}

	reader, writer := io.Pipe()
	if progress {
		plan.diagnostics = &archiveDiagnostics{}
	}
	archiveCtx, cancelArchive := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := writeTarLZ4Paths(archiveCtx, writer, plan)
		_ = writer.CloseWithError(err)
	}()
	displayName := plan.paths[0].inputPath
	if len(plan.paths) > 1 {
		displayName = fmt.Sprintf("%d paths", len(plan.paths))
	}

	src := &sourceFile{
		stream:                  reader,
		closer:                  reader,
		size:                    -1,
		knownSize:               false,
		uploadName:              uploadName,
		uploadURL:               uploadURLs[0],
		uploadURLParsed:         uploadParsed[0],
		uploadURLs:              uploadURLs,
		uploadURLParsedByServer: uploadParsed,
		displayName:             displayName,
		archive:                 &plan.report,
		archiveDiagnostics:      plan.diagnostics,
	}

	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			cancelArchive()
			_ = reader.Close()
			waitForArchiveProducer(done, archiveCleanupGrace)
		})
	}
	return src, cleanup, nil
}

func expandArchivePathPatterns(ctx context.Context, sourcePaths []string, expandWildcards bool) []string {
	if !expandWildcards {
		return sourcePaths
	}

	expanded := make([]string, 0, len(sourcePaths))
	for _, sourcePath := range sourcePaths {
		if ctx.Err() != nil {
			return nil
		}
		// Unix shells normally expand these before invoking idoud. Native
		// Windows shells may pass them through, and '*'/'?' cannot be literal
		// Windows filename characters, so expanding them here is unambiguous.
		if !strings.ContainsAny(sourcePath, "*?") {
			expanded = append(expanded, sourcePath)
			continue
		}
		matches, err := filepath.Glob(sourcePath)
		if err != nil || len(matches) == 0 {
			// Let the per-operand stat report this without losing other matches.
			expanded = append(expanded, sourcePath)
			continue
		}
		expanded = append(expanded, matches...)
	}
	return expanded
}

func prepareArchivePaths(ctx context.Context, sourcePaths []string) (*archivePlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(sourcePaths) == 0 {
		return nil, errMissingInput
	}

	plan := &archivePlan{paths: make([]archivePathSpec, 0, len(sourcePaths))}
	rootNames := make(map[string]int, len(sourcePaths))
	for _, sourcePath := range sourcePaths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		absPath, err := filepath.Abs(sourcePath)
		if err != nil {
			plan.report.skipped.add(sourcePath, err)
			continue
		}
		absPath = filepath.Clean(absPath)
		info, err := os.Lstat(absPath)
		if err != nil {
			plan.report.skipped.add(sourcePath, err)
			continue
		}
		if info.Mode()&os.ModeSocket != 0 {
			plan.report.skipped.add(sourcePath, errArchiveSocket)
			continue
		}

		rootName := archiveRootName(absPath)
		rootNames[rootName] = 0
		plan.paths = append(plan.paths, archivePathSpec{
			inputPath: sourcePath,
			absPath:   absPath,
			rootName:  rootName,
			initial:   info,
		})
	}
	if len(plan.paths) == 0 {
		return nil, plan.report.emptyError()
	}
	// Reserve all original names before assigning suffixes to duplicates.
	for i := range plan.paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec := &plan.paths[i]
		base := spec.rootName
		rootNames[base]++
		if rootNames[base] == 1 {
			continue
		}
		for {
			name := fmt.Sprintf("%s~%d", base, rootNames[base])
			if _, taken := rootNames[name]; !taken {
				spec.rootName = name
				rootNames[name] = 1
				plan.report.renamed.add(spec.inputPath, fmt.Errorf("stored as %q", name))
				break
			}
			rootNames[base]++
		}
	}
	return plan, nil
}

func archiveRootName(absPath string) string {
	name := strings.TrimSpace(filepath.Base(filepath.Clean(absPath)))
	if name == "" || name == "." || name == ".." || name == string(filepath.Separator) {
		return "root"
	}

	// This is one tar path component, even when the archive was created on
	// Windows. Escape backslashes and only the percent sequences that our
	// escaping can emit, so distinct Unix names stay distinct when extracted.
	name = strings.ReplaceAll(name, "/", "_")
	name = escapeArchiveName(name)
	name = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, name)
	name = strings.TrimSpace(name)
	if name == "" || name == "." || name == ".." {
		return "root"
	}
	return name
}

var archiveNameEscaper = strings.NewReplacer(
	"%25", "%2525",
	"%5C", "%255C",
	"%5c", "%255c",
	`\`, "%5C",
)

func escapeArchiveName(name string) string {
	if !strings.ContainsAny(name, `%\`) {
		return name
	}
	return archiveNameEscaper.Replace(name)
}

func archivePathComponents(rel string) string {
	return escapeArchiveName(filepath.ToSlash(rel))
}

// archiveSymlinkTarget escapes relative targets that stay inside the archived
// tree so they still resolve to the escaped entry names after extraction. It
// leaves absolute targets, targets outside the tree, and Windows links as-is,
// and never cleans or rewrites separators, ./, or ../ in the stored target.
func archiveSymlinkTarget(filePath, rootPath, target string) string {
	if runtime.GOOS == "windows" || target == "" || filepath.IsAbs(target) {
		return target
	}
	rel, err := filepath.Rel(rootPath, filepath.Join(filepath.Dir(filePath), target))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return target
	}
	return escapeArchiveName(target)
}

func waitForArchiveProducer(done <-chan struct{}, grace time.Duration) {
	if done == nil {
		return
	}
	if grace <= 0 {
		select {
		case <-done:
		default:
		}
		return
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

// A parallel LZ4 writer holds an input and output block per queued job,
// another pair being written and one input block being filled. Leave room
// for the uploader and read-ahead; one worker uses the synchronous writer.
func archiveCompressionWorkers(available int64, cpus int) int {
	if available <= 0 {
		return min(2, cpus)
	}
	blocks := (available / 4) / int64(lz4.Block4Mb)
	return int(max(1, min(int64(cpus), (blocks-3)/2)))
}

func writeTarLZ4Paths(ctx context.Context, dst io.Writer, plan *archivePlan) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(plan.paths) == 0 {
		return errMissingInput
	}
	available := streamMemoryAvailable()
	cpus := min(runtime.GOMAXPROCS(0), runtime.NumCPU())
	lz4Writer := lz4.NewWriter(dst)
	if err := lz4Writer.Apply(
		lz4.BlockSizeOption(lz4.Block4Mb),
		lz4.BlockChecksumOption(false),
		lz4.ChecksumOption(true),
		lz4.CompressionLevelOption(lz4.Fast),
		lz4.ConcurrencyOption(archiveCompressionWorkers(available, cpus)),
	); err != nil {
		return fmt.Errorf("configure LZ4 compressor: %w", err)
	}

	tarWriter := tar.NewWriter(lz4Writer)
	walkErr := writeTarPaths(ctx, tarWriter, plan, automaticArchivePrefetchPolicy(available, cpus))
	if walkErr != nil {
		// Concurrent LZ4 may still have compressed blocks queued. Drain those
		// asynchronously after cancellation so CLI shutdown never waits for the
		// whole abandoned pipeline; closing the pipe makes every write fail fast.
		go func() { _ = lz4Writer.Close() }()
		return fmt.Errorf("create tar.lz4 archive: %w", walkErr)
	}
	tarCloseErr := tarWriter.Close()
	if tarCloseErr != nil {
		go func() { _ = lz4Writer.Close() }()
		return fmt.Errorf("create tar.lz4 archive: %w", tarCloseErr)
	}
	lz4CloseErr := lz4Writer.Close()
	if lz4CloseErr != nil {
		return fmt.Errorf("create tar.lz4 archive: %w", lz4CloseErr)
	}
	return nil
}

type archivePrefetchPolicy struct {
	workers      int
	maxFileBytes int64
}

// automaticArchivePrefetchPolicy limits concurrent reads based on memory headroom.
// maxFileBytes controls eligibility; only the first buffer is read ahead.
func automaticArchivePrefetchPolicy(available int64, gomaxprocs int) archivePrefetchPolicy {
	if gomaxprocs < 1 {
		gomaxprocs = 1
	}
	if available > 0 && available < 64*1024*1024 {
		return archivePrefetchPolicy{}
	}

	workers := gomaxprocs * 2
	if workers > 16 {
		workers = 16
	}
	var budget int64
	switch {
	case available <= 0:
		if workers > 2 {
			workers = 2
		}
		budget = 16 * 1024 * 1024
	case available < 256*1024*1024:
		if workers > 2 {
			workers = 2
		}
		budget = available / 16
	case available < 1024*1024*1024:
		if workers > 4 {
			workers = 4
		}
		budget = available / 12
	default:
		budget = available / 16
	}
	if budget > archivePrefetchMaxBytes {
		budget = archivePrefetchMaxBytes
	}
	if budget < archiveMinSlotBytes {
		return archivePrefetchPolicy{}
	}
	maxFileBytes := budget / int64(workers)
	if maxFileBytes > archivePrefetchMaxFileBytes {
		maxFileBytes = archivePrefetchMaxFileBytes
	}
	if maxFileBytes < archiveMinSlotBytes {
		workers = int(budget / archiveMinSlotBytes)
		maxFileBytes = archiveMinSlotBytes
	}
	if workers < 1 {
		return archivePrefetchPolicy{}
	}
	return archivePrefetchPolicy{workers: workers, maxFileBytes: maxFileBytes}
}

func writeTarPaths(ctx context.Context, tarWriter *tar.Writer, plan *archivePlan, policy archivePrefetchPolicy) error {
	if policy.workers <= 0 || policy.maxFileBytes < archiveMinSlotBytes {
		return writeTarPathsSequential(ctx, tarWriter, plan)
	}
	return writeTarPathsPrefetched(ctx, tarWriter, plan, policy)
}

func writeTarPathPrefetched(ctx context.Context, tarWriter *tar.Writer, sourcePath, rootName string, policy archivePrefetchPolicy) error {
	plan := &archivePlan{paths: []archivePathSpec{{absPath: sourcePath, rootName: rootName}}}
	return writeTarPathsPrefetched(ctx, tarWriter, plan, policy)
}

var (
	errArchiveSocket   = errors.New("socket has no tar representation")
	errArchiveReplaced = errors.New("file replaced while archiving")
	errArchiveChanged  = errors.New("size or modification time changed while archiving")
)

// Only regular entries need a content read. Keep their original metadata
// with the header, even if a queue separates the walk from the read.
func buildArchiveHeader(spec archivePathSpec, filePath string, entry fs.DirEntry) (*tar.Header, fs.FileInfo, error) {
	info, err := entry.Info()
	if err != nil {
		return nil, nil, err
	}
	if entry.IsDir() != info.IsDir() {
		return nil, nil, errArchiveReplaced
	}
	if filePath == spec.absPath && spec.initial != nil && !sameArchiveFile(spec.initial, info) {
		return nil, nil, errArchiveReplaced
	}
	if info.Mode()&os.ModeSocket != 0 {
		return nil, nil, errArchiveSocket
	}

	linkTarget := ""
	if info.Mode()&os.ModeSymlink != 0 {
		linkTarget, err = os.Readlink(filePath)
		if err != nil {
			return nil, nil, err
		}
		linkTarget = archiveSymlinkTarget(filePath, spec.absPath, linkTarget)
	}
	header, err := tar.FileInfoHeader(info, linkTarget)
	if err != nil {
		return nil, nil, err
	}
	// The default tar writer rounds to the nearest second, which can put
	// newly created files in the future during immediate extraction.
	header.ModTime = header.ModTime.Truncate(time.Second)
	rel, err := filepath.Rel(spec.absPath, filePath)
	if err != nil {
		return nil, nil, err
	}
	header.Name = spec.rootName
	if rel != "." {
		header.Name = path.Join(spec.rootName, archivePathComponents(rel))
	}
	if info.IsDir() && !strings.HasSuffix(header.Name, "/") {
		header.Name += "/"
	}
	if !info.Mode().IsRegular() {
		return header, nil, nil
	}
	if filePath == spec.absPath && spec.initial != nil {
		// Detect changes since argument validation, not just since WalkDir.
		return header, spec.initial, nil
	}
	return header, info, nil
}

func sameArchiveFile(expected, actual fs.FileInfo) bool {
	return expected.Mode().Type() == actual.Mode().Type() && os.SameFile(expected, actual)
}

func (plan *archivePlan) walk(ctx context.Context, visit func(archiveOrderedEntry) error) error {
	for _, spec := range plan.paths {
		err := filepath.WalkDir(spec.absPath, func(name string, entry fs.DirEntry, walkErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if walkErr != nil {
				plan.report.skipped.add(name, walkErr)
				return nil
			}
			header, regular, err := buildArchiveHeader(spec, name, entry)
			if err != nil {
				plan.report.skipped.add(name, err)
				if entry.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			return visit(archiveOrderedEntry{filePath: name, header: header, regular: regular})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func writeTarPathSequential(ctx context.Context, tarWriter *tar.Writer, sourcePath, rootName string) error {
	plan := &archivePlan{paths: []archivePathSpec{{absPath: sourcePath, rootName: rootName}}}
	return writeTarPathsSequential(ctx, tarWriter, plan)
}

func writeTarPathsSequential(ctx context.Context, tarWriter *tar.Writer, plan *archivePlan) error {
	w := archiveWriter{tar: tarWriter, report: &plan.report, diagnostics: plan.diagnostics}
	plan.diagnostics.setStage(archiveScanning)
	err := plan.walk(ctx, func(entry archiveOrderedEntry) error {
		err := w.write(ctx, entry)
		plan.diagnostics.setStage(archiveScanning)
		return err
	})
	plan.diagnostics.setStage(archivePacking)
	return w.result(ctx, err)
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if r == nil || r.reader == nil {
		return 0, io.EOF
	}
	if r.ctx != nil {
		select {
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		default:
		}
	}
	return r.reader.Read(p)
}
