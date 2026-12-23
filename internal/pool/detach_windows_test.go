package pool

import "os/exec"

// detach does nothing: the job object holds every descendant.
func detach(*exec.Cmd) {}
