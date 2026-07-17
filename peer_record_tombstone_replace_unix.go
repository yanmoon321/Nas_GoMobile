//go:build !windows

package nasapp

import (
	"os"
	"path/filepath"
)

func replaceTombstoneFile(tempPath, destination string) error {
	if err := os.Rename(tempPath, destination); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(destination))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
