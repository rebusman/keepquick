//nolint:testpackage // domain-тесты используют только стандартную библиотеку.
package domain

import "testing"

func TestRecoveryPolicy(t *testing.T) {
	for _, tc := range []struct {
		name           string
		limit, returns int64
		want           JobStatus
	}{
		{"unlimited", 0, 100, StatusCreated},
		{"first", 2, 0, StatusCreated},
		{"last_return", 2, 1, StatusCreated},
		{"exhausted", 2, 2, StatusFailed},
		{"lowered_limit", 1, 2, StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := (RecoveryPolicy{MaxReturns: tc.limit}).Target(tc.returns); got != tc.want {
				t.Fatalf("target = %s, want %s", got, tc.want)
			}
		})
	}
}
