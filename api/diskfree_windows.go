//go:build windows

package api

import "golang.org/x/sys/windows"

// diskFree is the space left to the caller on the volume holding dir, 0 if unknown.
func diskFree(dir string) int64 {
	p, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0
	}
	var free uint64
	if windows.GetDiskFreeSpaceEx(p, &free, nil, nil) != nil {
		return 0
	}
	return int64(free)
}
