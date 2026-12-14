package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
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
		if ip.IsGlobalUnicast() && !ip.IsPrivate() {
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
