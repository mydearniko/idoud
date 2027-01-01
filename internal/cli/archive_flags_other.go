//go:build !linux && !darwin

package cli

import "os"

const uploadReadFlags = os.O_RDONLY
const archiveReadFlags = uploadReadFlags
