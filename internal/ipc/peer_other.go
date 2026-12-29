//go:build !linux

package ipc

import "net"

func readUnixPeer(net.Conn) (unixPeer, bool) { return unixPeer{}, false }
