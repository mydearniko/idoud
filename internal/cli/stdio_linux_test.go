package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"
)

// A real inherited fd 0 differs from io.Pipe and from an os.Pipe created
// inside the CLI. Keep the producer open until the child has exited.
func TestStdinRefusalWithSilentProducer(t *testing.T) {
	const helper = "IDOUD_TEST_SILENT_PRODUCER"
	if os.Getenv(helper) == "1" {
		os.Exit(Run(os.Args[3:]))
	}
	for _, size := range []string{"", "4096"} {
		name := "unknown"
		if size != "" {
			name = "declared"
		}
		t.Run(name, func(t *testing.T) {
			const chunk = 1024
			payload := bytes.Repeat([]byte("a"), chunk+1)
			received := make(chan []byte, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				base := "http://" + r.Host
				switch {
				case r.URL.Path == "/v1/uploads/prepare":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"url": base + "/AbC123", "uploadPath": "/AbC123/stdin.txt",
						"fileID": "AbC123", "fileName": "stdin.txt", "chunkSize": chunk,
						"nodes": []map[string]any{{"id": "primary", "publicUrl": base, "maxParallel": 2}},
					})
				case r.Method == http.MethodPut:
					data, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					select {
					case received <- data:
					default:
						t.Error("retried a permanent refusal")
					}
					http.Error(w, "rejected", http.StatusBadRequest)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			args := []string{"-test.run=^TestStdinRefusalWithSilentProducer$", "--", "--server", srv.URL, "--stdin", "--no-progress"}
			if size != "" {
				args = append(args, "--stdin-size", size)
			}
			cmd := exec.CommandContext(ctx, os.Args[0], args...)
			cmd.Env = append(os.Environ(), helper+"=1")
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			pipe, err := cmd.StdinPipe()
			requireNoError(t, err, "stdin: %v")
			defer pipe.Close()
			requireNoError(t, cmd.Start(), "start: %v")
			_, err = pipe.Write(payload)
			requireNoError(t, err, "write: %v")
			err = cmd.Wait()
			if ctx.Err() != nil || err == nil || cmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 || !bytes.Contains(stderr.Bytes(), []byte("400")) {
				t.Fatalf("permanent refusal: %v, stdout=%q stderr=%q", err, stdout.String(), stderr.String())
			}
			select {
			case got := <-received:
				if !bytes.Equal(got, payload[:chunk]) {
					t.Fatalf("wrong first PUT (%d bytes)", len(got))
				}
			default:
				t.Fatal("no PUT reached the receiver")
			}
		})
	}
}
