//go:build !linux

package cli

import (
	"context"
	"io"
)

func interruptibleDownloadOutput(_ context.Context, out io.Writer) (io.Writer, func()) {
	return out, func() {}
}
