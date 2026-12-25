//go:build !unix

package storage

import "os"

// lock only opens the file, as there is no flock here.
func lock(path string) (*os.File, error) { return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600) }
