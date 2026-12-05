package server

import (
	"net"

	"github.com/easydev-org/agentkit/wire"
)

func wireConn(nc net.Conn) *wire.Conn { return wire.NewConn(nc) }
