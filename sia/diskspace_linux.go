package sia

import "golang.org/x/sys/unix"

func diskSpace(dir string) (free, capacity uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	unit := uint64(st.Frsize)
	if unit == 0 {
		unit = uint64(st.Bsize)
	}
	if int64(st.Bavail) > 0 {
		free = st.Bavail * unit
	}
	return free, st.Blocks * unit, nil
}
