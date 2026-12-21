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

// specialPrefixes — специальные диапазоны IPv4 и IPv6 (RFC 6890), не являющиеся публичным
// интернетом. Адреса из них не должны быть целью загрузки. IPv4-mapped IPv6 (::ffff:0:0/96)
// сводится к IPv4 в dialPublic через Unmap и проверяется той же таблицей.
//
//nolint:gochecknoglobals // неизменяемая таблица диапазонов, парсится один раз при старте.
var specialPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),          // «эта сеть»
	netip.MustParsePrefix("10.0.0.0/8"),         // частные
	netip.MustParsePrefix("100.64.0.0/10"),      // shared address space (RFC 6598)
	netip.MustParsePrefix("127.0.0.0/8"),        // loopback
	netip.MustParsePrefix("169.254.0.0/16"),     // link-local
	netip.MustParsePrefix("172.16.0.0/12"),      // частные
	netip.MustParsePrefix("192.0.0.0/24"),       // назначения IETF
	netip.MustParsePrefix("192.0.2.0/24"),       // TEST-NET-1
	netip.MustParsePrefix("192.88.99.0/24"),     // 6to4 relay anycast
	netip.MustParsePrefix("192.168.0.0/16"),     // частные
	netip.MustParsePrefix("198.18.0.0/15"),      // бенчмарки
	netip.MustParsePrefix("198.51.100.0/24"),    // TEST-NET-2
	netip.MustParsePrefix("203.0.113.0/24"),     // TEST-NET-3
	netip.MustParsePrefix("240.0.0.0/4"),        // зарезервировано
	netip.MustParsePrefix("255.255.255.255/32"), // ограниченный широковещательный
	netip.MustParsePrefix("::/128"),             // неопределённый
	netip.MustParsePrefix("::1/128"),            // loopback
	netip.MustParsePrefix("64:ff9b::/96"),       // NAT64
	netip.MustParsePrefix("64:ff9b:1::/48"),     // NAT64 локального использования
	netip.MustParsePrefix("100::/64"),           // discard-only
	netip.MustParsePrefix("2001::/32"),          // Teredo
	netip.MustParsePrefix("2001:10::/28"),       // ORCHID
	netip.MustParsePrefix("2001:20::/28"),       // ORCHIDv2
	netip.MustParsePrefix("2001:db8::/32"),      // документация
	netip.MustParsePrefix("2002::/16"),          // 6to4
	netip.MustParsePrefix("fc00::/7"),           // уникальные локальные
	netip.MustParsePrefix("fe80::/10"),          // link-local
}

// nonPublicAddress сообщает, входит ли адрес в один из специальных диапазонов specialPrefixes.
func nonPublicAddress(ip netip.Addr) bool {
	for _, prefix := range specialPrefixes {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}
