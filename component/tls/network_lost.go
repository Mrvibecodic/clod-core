//go:build !windows

package tls

import "syscall"

var networkLost = []error{syscall.ENETDOWN, syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ECONNABORTED}
