package docker

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestDetectID(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 64)

	host := id[:12]
	for _, tc := range []struct {
		name, path, text, want string
	}{
		{"systemd", "proc/self/cgroup", "0::/system.slice/docker-" + id + ".scope\n", id},
		{"cgroupfs", "proc/self/cgroup", "2:cpu:/docker/" + id + "\n", id},
		{"private cgroup", "proc/self/mountinfo", "1 2 0:1 /data/containers/" + id + "/hostname /etc/hostname rw", id},
		{"Docker hostname", ".dockerenv", "", host},
		{"host without marker", "proc/self/cgroup", "0::/\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			root := fstest.MapFS{tc.path: {Data: []byte(tc.text)}}
			if got := detectID(root, host); got != tc.want {
				t.Errorf("detectID() = %q, want %q", got, tc.want)
			}
		})
	}
}
