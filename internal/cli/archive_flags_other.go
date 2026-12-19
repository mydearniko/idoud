//go:build !linux && !darwin

package cli

import "os"

const archiveReadFlags = os.O_RDONLY
