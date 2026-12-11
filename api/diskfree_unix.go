//go:build unix

package api

import "syscall"

// diskFree is the space left to an unprivileged writer on the file system holding dir, 0 if unknown.
func diskFree(dir string) int64 {
	var fs syscall.Statfs_t
	if syscall.Statfs(dir, &fs) != nil {
		return 0
	}
	return int64(fs.Bavail) * int64(fs.Bsize)
}
