package main

import (
	"os"
	"os/signal"

	"golang.org/x/sys/unix"

	"github.com/grinderz/quiesce/internal/cli"
	"github.com/grinderz/quiesce/internal/control"
)

// Set by the linker for release builds.
var version = "dev"

func main() {
	// Set the process-wide mask once before starting workers. An inherited
	// mask can otherwise strip owner access from new directories and sockets.
	const privateMask = 0o077
	unix.Umask(privateMask)

	// A broken stdout must return EPIPE to begin, so it can still end
	// the run before reporting failure to the backup process.
	signal.Ignore(unix.SIGPIPE)

	root := cli.NewRoot()
	root.Version = version

	if err := root.Execute(); err != nil {
		os.Exit(exitCode(err))
	}
}

func exitCode(err error) int {
	// Only an acknowledged end with a removed ticket can skip a retry.
	const inconsistentBackup = 3
	if control.IsEndWarning(err) {
		return inconsistentBackup
	}

	return 1
}
