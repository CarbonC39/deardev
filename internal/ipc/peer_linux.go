package ipc

import (
	"net"

	"golang.org/x/sys/unix"
)

func readUnixPeer(conn net.Conn) (unixPeer, bool) {
	socket, ok := conn.(*net.UnixConn)
	if !ok {
		return unixPeer{}, false
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return unixPeer{}, false
	}
	var cred *unix.Ucred
	err = raw.Control(func(fd uintptr) {
		cred, _ = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	})
	if err != nil || cred == nil || cred.Pid <= 0 {
		return unixPeer{}, false
	}
	return unixPeer{pid: int(cred.Pid), uid: int(cred.Uid)}, true
}
