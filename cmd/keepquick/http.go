package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"time"
)

func newHTTPClient(timeout time.Duration) *http.Client {
	const idleConnTimeout = 90 * time.Second
	transport := &http.Transport{
		DialContext: dialPublic, ForceAttemptHTTP2: true, IdleConnTimeout: idleConnTimeout,
	}
	return &http.Client{
		Transport: transport, Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func dialPublic(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.New("invalid platform address")
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, errors.New("platform DNS lookup failed")
	}
	dialer := &net.Dialer{}
	for _, ip := range ips {
		ip = ip.Unmap()
		if ip.IsGlobalUnicast() && !ip.IsPrivate() && !nonPublicAddress(ip) {
			conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if dialErr == nil {
				return conn, nil
			}
		}
	}
	if cause := ctx.Err(); cause != nil {
		return nil, fmt.Errorf("platform connection: %w", cause)
	}
	return nil, errors.New("no reachable public platform address")
}

// classEReserved — первый октет зарезервированного диапазона 240.0.0.0/4.
const classEReserved = 240

// nonPublicAddress определяет специальные диапазоны IPv4, не являющиеся публичным интернетом:
// shared address space 100.64.0.0/10 (RFC 6598), TEST-NET (RFC 5737) и зарезервированный
// 240.0.0.0/4. Такие адреса не должны быть целью загрузки.
func nonPublicAddress(ip netip.Addr) bool {
	if !ip.Is4() {
		return false
	}
	b := ip.As4()
	switch {
	case b[0] == 100 && b[1]&0xC0 == 0x40: // 100.64.0.0/10
		return true
	case b[0] == 192 && b[1] == 0 && b[2] == 2: // 192.0.2.0/24
		return true
	case b[0] == 198 && b[1] == 51 && b[2] == 100: // 198.51.100.0/24
		return true
	case b[0] == 203 && b[1] == 0 && b[2] == 113: // 203.0.113.0/24
		return true
	case b[0] >= classEReserved: // 240.0.0.0/4
		return true
	}
	return false
}
