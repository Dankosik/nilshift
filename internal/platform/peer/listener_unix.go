//go:build unix

package peer

import (
	"net"
	"strconv"
	"syscall"
)

func dualStackBind(lis net.Listener, address string) bool {
	tcp, ok := lis.(*net.TCPListener)
	if !ok {
		return false
	}
	addr, ok := tcp.Addr().(*net.TCPAddr)
	if !ok || !addr.IP.Equal(net.IPv6unspecified) || address != "0.0.0.0:"+strconv.Itoa(addr.Port) {
		return false
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return false
	}
	var dual bool
	err = raw.Control(func(fd uintptr) {
		only, err := syscall.GetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY)
		dual = err == nil && only == 0
	})
	return err == nil && dual
}
