//go:build !unix

package peer

import "net"

func dualStackBind(net.Listener, string) bool { return false }
