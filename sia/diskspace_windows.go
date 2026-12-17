package sia

import "golang.org/x/sys/windows"

func diskSpace(dir string) (free, capacity uint64, err error) {
	// GetDiskFreeSpaceEx needs a trailing backslash on a UNC name
	path, err := windows.UTF16PtrFromString(dir + `\`)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(path, &free, &capacity, nil)
	return free, capacity, err
}
