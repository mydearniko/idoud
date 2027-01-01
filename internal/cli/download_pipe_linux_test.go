package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func TestDownloadStdoutBlockedPipe(t *testing.T) {
	for _, reason := range []string{"interrupt", "later-range-failed", "poll-fallback"} {
		t.Run(reason, func(t *testing.T) {
			reader, writer, err := os.Pipe()
			requireNoError(t, err, "pipe")
			defer writer.Close()
			defer reader.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			const chunk = 2 << 20
			payload := make([]byte, chunk+1)
			payload[0] = 123
			release := make(chan struct{})
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Header.Get("Range") == fmt.Sprintf("bytes=0-%d", chunk-1) {
					return &http.Response{
						StatusCode: 206, ContentLength: chunk,
						Body:   io.NopCloser(bytes.NewReader(payload[:chunk])),
						Header: http.Header{"Content-Range": {fmt.Sprintf("bytes 0-%d/%d", chunk-1, len(payload))}},
					}, nil
				}
				select {
				case <-release:
					return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			})}
			ui := newTransferUI(transferUIConfig{enabled: true, kind: "download", source: "stdout"})
			d := downloader{opts: options{parallel: 2, requestTimeout: 5 * time.Second, downloadStdout: true}, client: client, ui: ui}
			plan := protocol.DownloadPlan{
				Size: int64(len(payload)), Ranges: stdoutTestRanges(payload, chunk),
				Mirrors: []protocol.DownloadMirror{{URL: "https://mirror.example/data", SupportsRange: true, MaxParallel: 2}},
			}
			done := make(chan error, 1)
			go func() {
				if reason == "poll-fallback" {
					_, err := (polledDownloadPipe{ctx, writer}).Write(payload)
					done <- err
					return
				}
				done <- d.downloadPlanToStdout(ctx, plan, writer)
			}()
			requireNoError(t, reader.SetReadDeadline(time.Now().Add(2*time.Second)), "deadline")
			var prefix [1]byte
			_, err = io.ReadFull(reader, prefix[:])
			requireNoError(t, err, "wait for first byte")
			if prefix[0] != payload[0] {
				t.Fatal("wrong prefix")
			}
			if reason != "poll-fallback" {
				if ui.transferred.Load() != 0 || ui.completedChunks.Load() != 0 {
					t.Fatalf("blocked stdout counted buffered data: %d bytes, %d parts", ui.transferred.Load(), ui.completedChunks.Load())
				}
				s := transferProgressSnapshot{kind: "download", source: "stdout", activity: ui.activity(time.Now())}
				if got := diagnoseTransferBottleneck(s, transferResourceSample{}); got.name != "output" {
					t.Fatalf("blocked pipe: %+v", got)
				}
			}
			if reason == "later-range-failed" {
				close(release)
			} else {
				cancel()
			}
			select {
			case err := <-done:
				if reason == "later-range-failed" {
					var status *downloadStatusError
					if !errors.As(err, &status) || status.status != 404 {
						t.Fatalf("lost mirror error: %v", err)
					}
				} else if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("write still waiting for the consumer")
			}
			if _, err := writer.Stat(); err != nil {
				t.Fatalf("caller lost its pipe: %v", err)
			}
		})
	}
}
