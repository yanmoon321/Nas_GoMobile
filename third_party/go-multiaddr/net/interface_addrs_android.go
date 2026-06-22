//go:build android

package manet

import (
	"net"

	"github.com/wlynxg/anet"
)

func interfaceAddrs() ([]net.Addr, error) {
	return anet.InterfaceAddrs()
}
