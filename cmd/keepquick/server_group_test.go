package main

import (
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHTTPServersFinishBeforeResultsAreConsumed(t *testing.T) {
	for _, count := range []int{0, 1, 3} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			completed := errors.New("server completed")
			servers := make([]func() error, count)
			for i := range servers {
				servers[i] = func() error { return completed }
			}
			var workers sync.WaitGroup
			results := startHTTPServers(&workers, servers)
			done := make(chan struct{})
			go func() { workers.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("server goroutines blocked while publishing results")
			}
			for range count {
				require.ErrorIs(t, <-results, completed)
			}
		})
	}
}
