package docker

import (
	"io/fs"
	"os"
	"regexp"
)

var (
	cgroupID        = regexp.MustCompile(`(?m)/docker[-/]([0-9a-f]{64})(?:\.scope)?(?:/|$)`)
	hostnameMountID = regexp.MustCompile(`/containers/([0-9a-f]{64})/hostname /etc/hostname `)
	shortID         = regexp.MustCompile(`^[0-9a-f]{12}$`)
)

// A host process normally has no container ID. A container with a private
// cgroup namespace can still expose its ID through the hostname bind mount.
func selfID() string {
	host, err := os.Hostname()
	if err != nil {
		host = ""
	}

	return detectID(os.DirFS("/"), host)
}

func detectID(root fs.FS, host string) string {
	if data, err := fs.ReadFile(root, "proc/self/cgroup"); err == nil {
		if match := cgroupID.FindSubmatch(data); match != nil {
			return string(match[1])
		}
	}

	if data, err := fs.ReadFile(root, "proc/self/mountinfo"); err == nil {
		if match := hostnameMountID.FindSubmatch(data); match != nil {
			return string(match[1])
		}
	}

	if _, err := fs.Stat(root, ".dockerenv"); err == nil && shortID.MatchString(host) {
		return host
	}

	return ""
}
