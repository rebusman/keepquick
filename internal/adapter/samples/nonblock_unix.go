//go:build unix

package samples

import "syscall"

// FIFO, подменённый после Stat, не должен блокировать OpenFile.
const nonblock = syscall.O_NONBLOCK
