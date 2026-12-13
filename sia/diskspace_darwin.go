package sia

import "golang.org/x/sys/unix"

func diskSpace(dir string) (free, capacity uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	if int64(st.Bavail) > 0 {
		free = st.Bavail * uint64(st.Bsize)
	}
	return free, st.Blocks * uint64(st.Bsize), nil
}
