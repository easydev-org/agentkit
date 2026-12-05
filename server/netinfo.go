// net_ifaces: the machine's interfaces in ONE shape on every OS. Go's net.Interfaces() already
// normalises netlink (Linux), GetAdaptersAddresses (Windows) and route sockets (BSD/macOS), so this is
// one code path with no shell and no per-OS text parsing — exactly the reason to keep it as an op
// rather than `exec ip addr` / `ifconfig` / `ipconfig`.
package server

import (
	"net"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

func (a *Agent) opNetIfaces(id uint64) *agentkitpb.Frame {
	ifaces, err := net.Interfaces()
	if err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	out := make([]*agentkitpb.NetIface, 0, len(ifaces))
	for _, ifi := range ifaces {
		ni := &agentkitpb.NetIface{Name: ifi.Name, Mtu: uint32(ifi.MTU),
			HardwareAddress: ifi.HardwareAddr.String(), Flags: flagNames(ifi.Flags)}
		addrs, _ := ifi.Addrs()
		for _, ad := range addrs {
			ipnet, ok := ad.(*net.IPNet)
			if !ok {
				continue
			}
			typ := "ipv4"
			if ipnet.IP.To4() == nil {
				typ = "ipv6"
			}
			prefix, _ := ipnet.Mask.Size()
			scope := ""
			// A v6 link-local address needs its interface as the zone; net.IPNet has no zone field.
			if typ == "ipv6" && ipnet.IP.IsLinkLocalUnicast() {
				scope = ifi.Name
			}
			ni.Addresses = append(ni.Addresses, &agentkitpb.NetAddr{
				Ip: ipnet.IP.String(), Type: typ, Prefix: uint32(prefix), Scope: scope})
		}
		out = append(out, ni)
	}
	return okFrame(id, &agentkitpb.Reply_NetIfaces{NetIfaces: &agentkitpb.NetIfacesReply{Ifaces: out}})
}

func flagNames(f net.Flags) []string {
	var out []string
	add := func(flag net.Flags, name string) {
		if f&flag != 0 {
			out = append(out, name)
		}
	}
	add(net.FlagUp, "up")
	add(net.FlagLoopback, "loopback")
	add(net.FlagBroadcast, "broadcast")
	add(net.FlagPointToPoint, "pointtopoint")
	add(net.FlagMulticast, "multicast")
	add(net.FlagRunning, "running")
	return out
}
