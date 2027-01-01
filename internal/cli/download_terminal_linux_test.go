package cli

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"
)

func TestRunDownloadTerminalPath(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("TERM", "xterm")
	t.Setenv("NO_COLOR", "1")
	t.Setenv("IDOUD_ASCII", "")
	t.Setenv("IDOUD_PROGRESS", "auto")
	t.Setenv("IDOUD_NO_PROGRESS", "")
	t.Setenv("IDOUD_TAB_PROGRESS", "off")
	t.Setenv(rangeReceiptsEnv, "")
	var hits atomic.Int64
	server := newDownloadPlanFixture(t, []byte("planned download"), "AbC123", "file.bin", &hits)
	defer server.Close()
	for _, tc := range []struct {
		name     string
		cols     uint16
		args     []string
		wantPath bool
	}{
		{"shared terminal", 96, nil, false},
		{"explicit result", 96, []string{"-o", "url"}, true},
		{"no progress", 96, []string{"-q"}, true},
		{"cut path", 6, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0)
			if err != nil {
				t.Skipf("no PTY available: %v", err)
			}
			defer master.Close()
			fd := int(master.Fd())
			requireNoError(t, unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0), "unlock PTY: %v")
			n, err := unix.IoctlGetUint32(fd, unix.TIOCGPTN)
			requireNoError(t, err, "get PTY number: %v")
			requireNoError(t, unix.IoctlSetWinsize(fd, unix.TIOCSWINSZ, &unix.Winsize{Row: 24, Col: tc.cols}), "set terminal width: %v")
			exit := func() int {
				tty, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
				requireNoError(t, err, "open PTY: %v")
				defer tty.Close()
				stdout, stderr := os.Stdout, os.Stderr
				defer func() { os.Stdout, os.Stderr = stdout, stderr }()
				os.Stdout, os.Stderr = tty, tty
				return Run(append([]string{"-D", server.URL + "/AbC123/file.bin"}, tc.args...))
			}()
			raw, err := io.ReadAll(master)
			if err != nil && !errors.Is(err, unix.EIO) { // Linux PTYs end with EIO after slave close.
				t.Fatal(err)
			}
			text := strings.ReplaceAll(string(raw), "\r\n", "\n")
			if exit != 0 || strings.Contains(text, "save  ") || strings.HasSuffix("\n"+text, "\nfile.bin\n") != tc.wantPath {
				t.Fatalf("exit=%d, want standalone path=%t: %q", exit, tc.wantPath, text)
			}
			if !tc.wantPath && (!strings.Contains(text, "download · file.bin") || !strings.Contains(text, "complete")) {
				t.Fatalf("missing destination or completion: %q", text)
			}
		})
	}
}
