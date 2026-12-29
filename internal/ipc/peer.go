package ipc

import (
	"context"
	"net"
)

type peerCredentialsKey struct{}

// PeerCredentials returns the kernel-provided credentials of the Unix socket caller.
func PeerCredentials(ctx context.Context) (pid, uid int, ok bool) {
	peer, ok := ctx.Value(peerCredentialsKey{}).(unixPeer)
	return peer.pid, peer.uid, ok
}

type unixPeer struct{ pid, uid int }

func withPeerCredentials(ctx context.Context, conn net.Conn) context.Context {
	if peer, ok := readUnixPeer(conn); ok {
		return context.WithValue(ctx, peerCredentialsKey{}, peer)
	}
	return ctx
}
