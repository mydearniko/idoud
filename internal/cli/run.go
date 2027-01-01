package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
)

const interruptExitCode = 130

// Run executes the CLI flow and returns an exit code.
func Run(args []string) int {
	return RunWithVersion(args, "dev")
}

// RunWithVersion executes the CLI flow with the build version available to
// commands such as self-update. Run remains available for embedders and tests.
func RunWithVersion(args []string, currentVersion string) int {
	if isVersionCommand(args) {
		fmt.Fprintf(os.Stdout, "idoud %s\n", currentVersion)
		return 0
	}
	if isUpdateCommand(args) {
		return runSelfUpdate(context.Background(), currentVersion)
	}
	return runTransfer(args)
}

func isVersionCommand(args []string) bool {
	if len(args) != 1 {
		return false
	}
	switch strings.TrimSpace(args[0]) {
	case "-v", "-V", "--version":
		return true
	default:
		return false
	}
}

func runTransfer(args []string) int {
	var out primaryOutput
	automaticStdin := canReadAutomaticStdin(os.Stdin)

	if len(args) == 0 && !automaticStdin {
		out.printHelp(usageText())
		return 0
	}

	opts, filePath, err := parseFlagsWithAutomaticStdin(args, automaticStdin)
	if err != nil {
		out.mode = detectRequestedOutputMode(args)
		if errors.Is(err, errHelpAll) {
			out.printHelp(usageAllText())
			return 0
		}
		if errors.Is(err, flag.ErrHelp) {
			out.printHelp(usageText())
			return 0
		}
		out.printUsageError(err)
		return 2
	}
	out.mode = opts.outputMode
	opts.rangeReceipts = rangeReceiptsEnabled(os.Getenv(rangeReceiptsEnv))
	ctx, stopSignals := newInterruptContext()
	defer stopSignals()

	bind, err := resolveBindAddr(opts.bindInterface)
	if err != nil {
		bindErr := fmt.Errorf("--interface: %w", err)
		out.printInputError(bindErr)
		op := "upload"
		if opts.download {
			op = "download"
		}
		strictWriteWall(op, 1, bindErr)
		return 1
	}

	if opts.download {
		transport := buildTransport(opts.insecureTLS, opts.noIPv6, downloadTransportParallel(opts), "", bind)
		// Size the larger buffer for the payload direction. GETs only send
		// headers, so keep net/http's default write buffer per connection.
		transport.WriteBufferSize = 0
		transport.ReadBufferSize = 64 << 10
		client := &http.Client{
			Transport: strictWrapTransport(transport),
			Timeout:   downloadTimeout(opts),
		}
		d := &downloader{opts: opts, client: client}
		outputPath, err := d.download(ctx, filePath)
		if err != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				out.printTransferCanceled("download")
				strictWriteWall("download", interruptExitCode, ctx.Err())
				return interruptExitCode
			}
			out.printDownloadError(err)
			strictWriteWall("download", 1, err)
			return 1
		}
		strictWriteWallInfo("download", 0, nil, strictRunInfo{OutPath: outputPath})
		out.printDownloadSuccess(outputPath, !opts.outputExplicit && d.ui != nil && d.ui.destinationShown)
		return 0
	}

	src, cleanup, err := openSource(ctx, filePath, opts)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			out.printTransferCanceled("upload")
			strictWriteWall("upload", interruptExitCode, ctx.Err())
			return interruptExitCode
		}
		out.printInputError(err)
		strictWriteWall("upload", 1, err)
		return 1
	}
	var cleanupOnce sync.Once
	safeCleanup := func() { cleanupOnce.Do(cleanup) }
	defer safeCleanup()
	stopCancellationCleanup := context.AfterFunc(ctx, safeCleanup)
	defer stopCancellationCleanup()

	resumeID, err := configureUploadResume(ctx, &opts, src)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			out.printTransferCanceled("upload")
			strictWriteWall("upload", interruptExitCode, ctx.Err())
			return interruptExitCode
		}
		out.printInputError(err)
		strictWriteWall("upload", 1, err)
		return 1
	}

	client := &http.Client{
		Transport: strictWrapTransport(buildTransport(opts.insecureTLS, opts.noIPv6, opts.parallel, "", bind)),
	}
	chunkClients := buildChunkClients(opts, bind)

	u := &uploader{
		opts:         opts,
		resumeID:     resumeID,
		client:       client,
		chunkClients: chunkClients,
		routes:       newRouteCircuitSet(),
		routeLimits:  newRouteLimiterSet(),
		chunkIPs: &chunkOriginIPSet{
			seen: make(map[string]struct{}),
		},
	}
	if len(chunkClients) > 0 && opts.http2Connections > 0 {
		u.chunkBodyLanes = make(chan int, len(chunkClients))
		for i := range chunkClients {
			u.chunkBodyLanes <- i
		}
	}
	if opts.subdomains > 0 {
		u.subdomains = newUploadSubdomainPoolRange(0, opts.subdomains)
	} else if shouldCreateAutomaticUploadSubdomains(opts) {
		u.subdomains = newUploadSubdomainPool(opts.parallel)
	}

	finalURL, err := u.upload(ctx, src)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			out.printTransferCanceled("upload")
			strictWriteWall("upload", interruptExitCode, ctx.Err())
			return interruptExitCode
		}
		out.printUploadError(err)
		strictWriteWall("upload", 1, err)
		return 1
	}
	strictInfo := strictRunInfo{}
	if !opts.stdin && !opts.archive {
		strictInfo.SrcPath = filePath
		if src.knownSize {
			strictInfo.SrcSize = src.size
		}
	}
	strictWriteWallInfo("upload", 0, nil, strictInfo)
	if resumeID != "" {
		_ = completeUploadResume(ctx, resumeID, u.opts.uploadKey)
	}

	out.printSuccess(src, finalURL)
	return 0
}

func shouldCreateAutomaticUploadSubdomains(opts options) bool {
	// The speed-test endpoint does not return an upload plan that replaces this
	// pool. Generating 1.idoud.cc..N.idoud.cc there therefore turns a benchmark
	// into DNS failures once the configured DNS set is exhausted. An
	// explicitly requested --subdomains value is still handled by the caller.
	return !opts.speedtest &&
		len(opts.serverBases) == 1 &&
		len(opts.forcedIPs) == 0 &&
		shouldUseBrowserSubdomains(opts.serverBase, opts.noSubdomains)
}

func newInterruptContext() (context.Context, context.CancelFunc) {
	ctx, rawStop := signal.NotifyContext(context.Background(), os.Interrupt)
	var stopOnce sync.Once
	stop := func() { stopOnce.Do(rawStop) }
	// Restore the operating system's default interrupt behavior immediately
	// after the first Ctrl+C. The first press performs graceful cancellation;
	// a second press can then force termination instead of being swallowed.
	go func() {
		<-ctx.Done()
		stop()
	}()
	return ctx, stop
}

func effectiveUploadBodyConcurrency(parallel int, configured int, streaming ...bool) int {
	if configured > 0 {
		return configured
	}
	if len(streaming) > 0 && streaming[0] && parallel > defaultStreamBodyWrites {
		return defaultStreamBodyWrites
	}
	if parallel > defaultMaxUploadBodyWrites {
		return defaultMaxUploadBodyWrites
	}
	return parallel
}

func buildChunkClients(opts options, bind bindConfig) []*http.Client {
	if opts.http2Connections > 0 {
		clients := make([]*http.Client, 0, opts.http2Connections)
		for i := 0; i < opts.http2Connections; i++ {
			forcedIP := ""
			if len(opts.forcedIPs) > 0 {
				forcedIP = opts.forcedIPs[i%len(opts.forcedIPs)]
			}
			clients = append(clients, &http.Client{
				Transport: strictWrapTransport(buildHTTP2Transport(opts.insecureTLS, opts.noIPv6, opts.parallel, forcedIP, bind)),
			})
		}
		return clients
	}
	if len(opts.forcedIPs) == 0 {
		return nil
	}
	clients := make([]*http.Client, 0, len(opts.forcedIPs))
	for _, ip := range opts.forcedIPs {
		clients = append(clients, &http.Client{
			Transport: strictWrapTransport(buildTransport(opts.insecureTLS, opts.noIPv6, opts.parallel, ip, bind)),
		})
	}
	return clients
}
