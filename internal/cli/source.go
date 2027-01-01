package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// Compare the opened file, not just its name. A redirected descriptor can
// start partway through a file and need not have a usable pathname at all.
type uploadInput struct {
	file    *os.File
	initial os.FileInfo
}

var errUploadInputChanged = errors.New("input file changed during upload; retry with a stable file")

func (src *sourceFile) checkInput() error {
	in := src.input
	if in == nil {
		return nil
	}
	info, err := in.file.Stat()
	if err != nil {
		return fmt.Errorf("%w: %w", errUploadInputChanged, err)
	}
	if info.Size() != in.initial.Size() || !info.ModTime().Equal(in.initial.ModTime()) ||
		inputVersion(info) != inputVersion(in.initial) {
		return errUploadInputChanged
	}
	return nil
}

func (src *sourceFile) checkInputPath() error {
	if src.input != nil && !src.fromStdin {
		info, err := os.Stat(src.displayName)
		if err != nil || !os.SameFile(info, src.input.initial) {
			return errUploadInputChanged
		}
	}
	return src.checkInput()
}

func openSource(ctx context.Context, filePath string, opts options) (*sourceFile, func(), error) {
	if opts.archive {
		paths := opts.archivePaths
		if len(paths) == 0 {
			paths = []string{filePath}
		}
		return openArchiveSources(ctx, paths, opts)
	}
	if opts.stdin {
		return openStdinSource(ctx, os.Stdin, opts)
	}

	file, err := os.OpenFile(filePath, uploadReadFlags, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open file failed: %w", err)
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, fmt.Errorf("file stat failed: %w", err)
	}
	if stat.IsDir() {
		_ = file.Close()
		archivePath, absErr := filepath.Abs(filePath)
		if absErr != nil {
			archivePath = filePath
		}
		archiveName := sanitizeFilename(archiveRootName(archivePath)) + ".tar.lz4"
		return nil, nil, fmt.Errorf("%s is a directory; use `idoud -z %s` to upload it as %s", filePath, filePath, archiveName)
	}

	if !stat.Mode().IsRegular() {
		_ = file.Close()
		return nil, nil, errors.New("upload path is not a regular file; pipe its contents to idoud --stdin")
	}
	name := sanitizeFilename(opts.nameOverride)
	if strings.TrimSpace(opts.nameOverride) == "" {
		name = filepath.Base(filePath)
	} else if !filenameHasExtension(name) {
		_, extension, detectErr := sniffFileExtension(io.NewSectionReader(file, 0, stat.Size()))
		if detectErr != nil {
			_ = file.Close()
			return nil, nil, fmt.Errorf("detect file type failed: %w", detectErr)
		}
		name = appendDetectedExtension(name, extension)
	}
	name = sanitizeFilename(name)
	uploadURLs, uploadParsed, parseErr := buildUploadTargets(opts, name)
	if parseErr != nil {
		_ = file.Close()
		return nil, nil, parseErr
	}

	src := &sourceFile{
		readerAt:                file,
		closer:                  file,
		size:                    stat.Size(),
		knownSize:               true,
		uploadName:              name,
		uploadURL:               uploadURLs[0],
		uploadURLParsed:         uploadParsed[0],
		uploadURLs:              uploadURLs,
		uploadURLParsedByServer: uploadParsed,
		displayName:             filePath,
		input:                   &uploadInput{file: file, initial: stat},
	}
	cleanup := func() {
		if src.closer != nil {
			_ = src.closer.Close()
		}
	}
	return src, cleanup, nil
}

func canReadAutomaticStdin(stdin *os.File) bool {
	if stdin == nil {
		return false
	}
	stat, err := stdin.Stat()
	return err == nil && stat.Mode()&os.ModeCharDevice == 0
}

// Detection and upload share one sequential reader. Replay the inspected
// bytes first, then use the current phase's cancellation for pipe reads.
type stdinPipe struct {
	ctx    context.Context
	file   *os.File
	prefix []byte
}

func (p *stdinPipe) Read(dst []byte) (int, error) {
	if err := p.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p.prefix) != 0 {
		n := copy(dst, p.prefix)
		p.prefix = p.prefix[n:]
		return n, nil
	}
	return p.readPipe(dst)
}

func openStdinSource(ctx context.Context, stdin *os.File, opts options) (*sourceFile, func(), error) {
	if stdin == nil {
		return nil, nil, errors.New("stdin is unavailable")
	}
	stat, err := stdin.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("stdin stat failed: %w", err)
	}
	if stat.Mode()&os.ModeCharDevice != 0 {
		return nil, nil, errors.New("stdin is a TTY; pipe data or pass a file path")
	}
	var offset, remaining int64
	var stream io.Reader = stdin
	var pipe *stdinPipe
	if stat.Mode().IsRegular() {
		offset, err = stdin.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, nil, fmt.Errorf("stdin position: %w", err)
		}
		remaining = max(0, stat.Size()-offset)
	} else {
		if before, after, changed := tuneStdinPipeBuffer(stdin); changed && opts.debug {
			stderrLogf("debug stdin_pipe_size before=%d after=%d", before, after)
		}
		pipe = &stdinPipe{ctx: ctx, file: stdin}
		stream = pipe
	}

	name := sanitizeFilename(opts.nameOverride)
	needsExtension := strings.TrimSpace(opts.nameOverride) == "" || !filenameHasExtension(name)
	if needsExtension {
		var prefix []byte
		var extension string
		if stat.Mode().IsRegular() {
			sniffSize := remaining
			if opts.stdinSize > 0 && opts.stdinSize < sniffSize {
				sniffSize = opts.stdinSize
			}
			_, extension, err = sniffFileExtension(io.NewSectionReader(stdin, offset, sniffSize))
		} else {
			sniffReader := stream
			if opts.stdinSize > 0 {
				sniffReader = io.LimitReader(stream, opts.stdinSize)
			}
			if transferProgressEnabled(opts) {
				stop := watchSourcePreparation(opts)
				defer stop()
			}
			prefix, extension, err = sniffFileExtension(sniffReader)
			pipe.prefix = prefix
		}
		if err != nil {
			return nil, nil, fmt.Errorf("detect stdin file type failed: %w", err)
		}
		if strings.TrimSpace(opts.nameOverride) == "" {
			name = "stdin"
		}
		name = appendDetectedExtension(name, extension)
	}
	name = sanitizeFilename(name)

	uploadURLs, uploadParsed, parseErr := buildUploadTargets(opts, name)
	if parseErr != nil {
		return nil, nil, parseErr
	}
	src := &sourceFile{
		stream:                  stream,
		size:                    -1,
		knownSize:               false,
		uploadName:              name,
		uploadURL:               uploadURLs[0],
		uploadURLParsed:         uploadParsed[0],
		uploadURLs:              uploadURLs,
		uploadURLParsedByServer: uploadParsed,
		displayName:             "stdin",
		fromStdin:               true,
	}

	if stat.Mode().IsRegular() {
		src.input = &uploadInput{file: stdin, initial: stat}
	}
	if opts.stdinSize > 0 {
		src.size = opts.stdinSize
		src.knownSize = true
		return src, func() {}, nil
	}

	if stat.Mode().IsRegular() {
		src.readerAt = io.NewSectionReader(stdin, offset, remaining)
		src.stream = nil
		src.size = remaining
		src.knownSize = true
	}

	return src, func() {}, nil
}

func buildUploadTargets(opts options, name string) ([]string, []*url.URL, error) {
	bases := opts.serverBases
	if len(bases) == 0 {
		if opts.serverBase == nil {
			return nil, nil, errors.New("missing server base")
		}
		bases = []*url.URL{opts.serverBase}
	}

	uploadURLs := make([]string, 0, len(bases))
	parsedURLs := make([]*url.URL, 0, len(bases))

	for _, base := range bases {
		var uploadURL string
		if opts.speedtest {
			uploadURL = buildSpeedtestUploadURL(base, name)
		} else {
			uploadURL = buildUploadURL(base, name)
		}
		parsedUploadURL, err := url.Parse(uploadURL)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid upload URL: %w", err)
		}
		uploadURLs = append(uploadURLs, uploadURL)
		parsedURLs = append(parsedURLs, parsedUploadURL)
	}

	return uploadURLs, parsedURLs, nil
}

func (src *sourceFile) uploadTargetForChunk(chunkIndex int64) (string, *url.URL) {
	if src == nil {
		return "", nil
	}

	if len(src.uploadURLs) == 0 {
		return src.uploadURL, src.uploadURLParsed
	}

	index := 0
	if len(src.uploadURLs) > 1 && chunkIndex >= 0 {
		if len(src.uploadTargetSchedule) > 0 {
			index = src.uploadTargetSchedule[int(chunkIndex%int64(len(src.uploadTargetSchedule)))]
		} else {
			index = int(chunkIndex % int64(len(src.uploadURLs)))
		}
		if index < 0 || index >= len(src.uploadURLs) {
			index = int(chunkIndex % int64(len(src.uploadURLs)))
		}
	}

	rawURL := src.uploadURLs[index]
	if index < len(src.uploadURLParsedByServer) && src.uploadURLParsedByServer[index] != nil {
		return rawURL, src.uploadURLParsedByServer[index]
	}
	return rawURL, src.uploadURLParsed
}

func (src *sourceFile) isChunkCommitted(chunkIndex int64) bool {
	if src == nil || chunkIndex < 0 {
		return false
	}
	src.committedMu.Lock()
	defer src.committedMu.Unlock()
	if src.committedChunks == nil {
		return false
	}
	_, ok := src.committedChunks[chunkIndex]
	return ok
}

func (src *sourceFile) markChunkCommitted(chunkIndex int64) {
	if src == nil || chunkIndex < 0 {
		return
	}
	src.committedMu.Lock()
	defer src.committedMu.Unlock()
	if src.committedChunks == nil {
		src.committedChunks = make(map[int64]struct{})
	}
	src.committedChunks[chunkIndex] = struct{}{}
}
