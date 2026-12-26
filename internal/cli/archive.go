package cli

import (
	"archive/tar"
	"context"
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

type archivePathSpec struct {
	inputPath string
	absPath   string
	rootName  string
	initial   fs.FileInfo
}

func openArchiveSources(sourcePaths []string, opts options) (*sourceFile, func(), error) {
	expandedPaths, err := expandArchivePathPatterns(sourcePaths, runtime.GOOS == "windows")
	if err != nil {
		return nil, nil, err
	}
	paths, err := prepareArchivePaths(expandedPaths)
	if err != nil {
		return nil, nil, err
	}

	uploadName := opts.nameOverride
	if strings.TrimSpace(uploadName) == "" {
		if len(paths) == 1 {
			uploadName = sanitizeFilename(paths[0].rootName) + ".tar.lz4"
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
	archiveCtx, cancelArchive := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := writeTarLZ4Paths(archiveCtx, writer, paths)
		_ = writer.CloseWithError(err)
	}()
	displayName := paths[0].inputPath
	if len(paths) > 1 {
		displayName = fmt.Sprintf("%d paths", len(paths))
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
		archive:                 true,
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

func expandArchivePathPatterns(sourcePaths []string, expandWildcards bool) ([]string, error) {
	if !expandWildcards {
		return append([]string(nil), sourcePaths...), nil
	}

	expanded := make([]string, 0, len(sourcePaths))
	for _, sourcePath := range sourcePaths {
		// Unix shells normally expand these before invoking idoud. Native
		// Windows shells may pass them through, and '*'/'?' cannot be literal
		// Windows filename characters, so expanding them here is unambiguous.
		if !strings.ContainsAny(sourcePath, "*?") {
			expanded = append(expanded, sourcePath)
			continue
		}
		matches, err := filepath.Glob(sourcePath)
		if err != nil {
			return nil, fmt.Errorf("invalid archive path pattern %q: %w", sourcePath, err)
		}
		if len(matches) == 0 {
			// Preserve the original token so the normal stat error identifies the
			// unmatched operand instead of silently creating an empty archive.
			expanded = append(expanded, sourcePath)
			continue
		}
		expanded = append(expanded, matches...)
	}
	return expanded, nil
}

func prepareArchivePaths(sourcePaths []string) ([]archivePathSpec, error) {
	if len(sourcePaths) == 0 {
		return nil, errMissingInput
	}

	paths := make([]archivePathSpec, 0, len(sourcePaths))
	rootOwners := make(map[string]string, len(sourcePaths))
	for _, sourcePath := range sourcePaths {
		absPath, err := filepath.Abs(sourcePath)
		if err != nil {
			return nil, fmt.Errorf("resolve archive path %q failed: %w", sourcePath, err)
		}
		absPath = filepath.Clean(absPath)
		info, err := os.Lstat(absPath)
		if err != nil {
			return nil, fmt.Errorf("archive path stat failed for %q: %w", sourcePath, err)
		}
		if info.Mode()&os.ModeSocket != 0 {
			return nil, fmt.Errorf("cannot archive socket %q", sourcePath)
		}

		rootName := archiveRootName(absPath)
		if previous, exists := rootOwners[rootName]; exists {
			return nil, fmt.Errorf("archive paths %q and %q both map to top-level entry %q", previous, sourcePath, rootName)
		}
		rootOwners[rootName] = sourcePath
		paths = append(paths, archivePathSpec{
			inputPath: sourcePath,
			absPath:   absPath,
			rootName:  rootName,
			initial:   info,
		})
	}
	return paths, nil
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

func writeTarLZ4Paths(ctx context.Context, dst io.Writer, paths []archivePathSpec) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(paths) == 0 {
		return errMissingInput
	}
	lz4Writer := lz4.NewWriter(dst)
	if err := lz4Writer.Apply(
		lz4.BlockSizeOption(lz4.Block4Mb),
		lz4.BlockChecksumOption(false),
		lz4.ChecksumOption(true),
		lz4.CompressionLevelOption(lz4.Fast),
		lz4.ConcurrencyOption(0),
	); err != nil {
		return fmt.Errorf("configure LZ4 compressor: %w", err)
	}

	tarWriter := tar.NewWriter(lz4Writer)
	walkErr := writeTarPaths(ctx, tarWriter, paths)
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

func writeTarPaths(ctx context.Context, tarWriter *tar.Writer, paths []archivePathSpec) error {
	if len(paths) == 0 {
		return errMissingInput
	}
	policy := automaticArchivePrefetchPolicy(streamMemoryAvailable(), runtime.GOMAXPROCS(0))
	if policy.workers <= 0 || policy.maxFileBytes < archiveMinSlotBytes {
		return writeTarPathsSequential(ctx, tarWriter, paths)
	}
	return writeTarPathsPrefetched(ctx, tarWriter, paths, policy)
}

func writeTarPathPrefetched(ctx context.Context, tarWriter *tar.Writer, sourcePath, rootName string, policy archivePrefetchPolicy) error {
	return writeTarPathsPrefetched(ctx, tarWriter, []archivePathSpec{{absPath: sourcePath, rootName: rootName}}, policy)
}

// Only regular entries need a content read. Keep their original metadata
// with the header, even if a queue separates the walk from the read.
func buildArchiveHeader(spec archivePathSpec, filePath string, entry fs.DirEntry) (*tar.Header, fs.FileInfo, error) {
	info, err := entry.Info()
	if err != nil {
		return nil, nil, fmt.Errorf("stat %q: %w", filePath, err)
	}
	if filePath == spec.absPath && spec.initial != nil {
		if err := checkArchiveFile(filePath, spec.initial, info); err != nil {
			return nil, nil, err
		}
	}
	if info.Mode()&os.ModeSocket != 0 {
		// Sockets have no persistent payload and are not representable in a
		// portable tar archive. This matches conventional tar behavior.
		return nil, nil, nil
	}

	linkTarget := ""
	if info.Mode()&os.ModeSymlink != 0 {
		linkTarget, err = os.Readlink(filePath)
		if err != nil {
			return nil, nil, fmt.Errorf("read symlink %q: %w", filePath, err)
		}
		linkTarget = archiveSymlinkTarget(filePath, spec.absPath, linkTarget)
	}
	header, err := tar.FileInfoHeader(info, linkTarget)
	if err != nil {
		return nil, nil, fmt.Errorf("create tar header for %q: %w", filePath, err)
	}
	// The default tar writer rounds to the nearest second, which can put
	// newly created files in the future during immediate extraction.
	header.ModTime = header.ModTime.Truncate(time.Second)
	rel, err := filepath.Rel(spec.absPath, filePath)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve archive path for %q: %w", filePath, err)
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
	return header, info, nil
}

func checkArchiveFile(name string, expected, actual fs.FileInfo) error {
	if expected.Mode().Type() != actual.Mode().Type() || !os.SameFile(expected, actual) {
		return fmt.Errorf("file %q replaced while archiving", name)
	}
	if expected.Mode().IsRegular() {
		if actual.Size() < expected.Size() {
			return fmt.Errorf("file %q shrank while archiving: %w", name, io.ErrUnexpectedEOF)
		}
		if actual.Size() != expected.Size() || !actual.ModTime().Equal(expected.ModTime()) {
			return fmt.Errorf("file %q changed while archiving", name)
		}
	}
	return nil
}

func openArchiveFile(name string, expected fs.FileInfo) (*os.File, error) {
	f, err := os.OpenFile(name, archiveReadFlags, 0)
	if err != nil {
		return nil, fmt.Errorf("open %q while archiving: %w", name, err)
	}
	info, err := f.Stat()
	if err == nil {
		err = checkArchiveFile(name, expected, info)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// Recheck the path while the original descriptor is still open. Reading
// exactly the advertised length alone misses appends and replacements.
func finishArchiveFile(f *os.File, expected fs.FileInfo, readErr error) error {
	if readErr != nil {
		_ = f.Close()
		return fmt.Errorf("read %q while archiving: %w", f.Name(), readErr)
	}
	info, err := os.Lstat(f.Name())
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return fmt.Errorf("close %q while archiving: %w", f.Name(), closeErr)
	}
	return checkArchiveFile(f.Name(), expected, info)
}

func writeArchiveFileDirect(ctx context.Context, tarWriter *tar.Writer, filePath string, expected fs.FileInfo, copyBuffer []byte) error {
	file, err := openArchiveFile(filePath, expected)
	if err != nil {
		return err
	}
	return writeArchiveRest(ctx, tarWriter, file, expected, expected.Size(), copyBuffer)
}

func writeArchiveRest(ctx context.Context, tarWriter *tar.Writer, file *os.File, expected fs.FileInfo, remaining int64, copyBuffer []byte) error {
	written, copyErr := io.CopyBuffer(tarWriter, &contextReader{
		ctx:    ctx,
		reader: io.LimitReader(file, remaining),
	}, copyBuffer)
	if copyErr == nil && written != remaining {
		copyErr = io.ErrUnexpectedEOF
	}
	return finishArchiveFile(file, expected, copyErr)
}

func writeTarPathSequential(ctx context.Context, tarWriter *tar.Writer, sourcePath, rootName string) error {
	return writeTarPathsSequential(ctx, tarWriter, []archivePathSpec{{absPath: sourcePath, rootName: rootName}})
}

func writeTarPathsSequential(ctx context.Context, tarWriter *tar.Writer, paths []archivePathSpec) error {
	if len(paths) == 0 {
		return errMissingInput
	}
	copyBuffer := make([]byte, archiveCopyBufferSize)
	for _, archivePath := range paths {
		if err := writeTarPathSequentialWithBuffer(ctx, tarWriter, archivePath, copyBuffer); err != nil {
			return err
		}
	}
	return nil
}

func writeTarPathSequentialWithBuffer(ctx context.Context, tarWriter *tar.Writer, spec archivePathSpec, copyBuffer []byte) error {
	return filepath.WalkDir(spec.absPath, func(filePath string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			return fmt.Errorf("walk %q: %w", filePath, walkErr)
		}

		header, regular, err := buildArchiveHeader(spec, filePath, entry)
		if err != nil {
			return err
		}
		if header == nil {
			return nil
		}
		if err := tarWriter.WriteHeader(header); err != nil {
			return fmt.Errorf("write tar header for %q: %w", filePath, err)
		}
		if regular == nil {
			return nil
		}
		return writeArchiveFileDirect(ctx, tarWriter, filePath, regular, copyBuffer)
	})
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
