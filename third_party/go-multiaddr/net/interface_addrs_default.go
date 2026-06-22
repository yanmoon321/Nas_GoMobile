//go:build !android

package manet

import "net"

func interfaceAddrs() ([]net.Addr, error) {
	return net.InterfaceAddrs()
}
