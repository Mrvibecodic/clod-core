package tls

import "syscall"

// WSAENETDOWN, WSAENETUNREACH, WSAEHOSTUNREACH
var networkLost = []error{syscall.Errno(10050), syscall.Errno(10051), syscall.Errno(10065)}
