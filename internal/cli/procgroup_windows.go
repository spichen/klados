//go:build windows

package cli

import (
	"os/exec"
	"time"
)

func setChildProcessGroup(_ *exec.Cmd) {}

func terminateChildProcess(cmd *exec.Cmd, waitCh <-chan error) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
	select {
	case <-waitCh:
	case <-time.After(5 * time.Second):
	}
}
