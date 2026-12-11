//go:build !windows

package job

import "os"

func openRecord(path string) (*os.File, error) { return os.Open(path) }
