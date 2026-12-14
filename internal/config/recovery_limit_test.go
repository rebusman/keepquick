package config_test

import (
	"strings"
	"testing"
)

func TestRecoveryMaxReturns(t *testing.T) {
	for _, tc := range []struct {
		name, value  string
		set, invalid bool
		want         int64
	}{
		{name: "default"},
		{name: "unlimited", value: "0", set: true},
		{name: "limited", value: "2", set: true, want: 2},
		{name: "negative", value: "-1", set: true, invalid: true},
		{name: "empty", set: true, invalid: true},
		{name: "fraction", value: "1.5", set: true, invalid: true},
		{name: "text", value: "bad", set: true, invalid: true},
		{name: "overflow", value: "9223372036854775808", set: true, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{}
			if tc.set {
				env["RECOVERY_MAX_RETURNS"] = tc.value
			}
			c, err := load(t, env)
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "RECOVERY_MAX_RETURNS") {
					t.Fatalf("expected named configuration error, got %v", err)
				}
				return
			}
			if err != nil || c.RecoveryMaxReturns != tc.want {
				t.Fatalf("limit=%d err=%v; want %d", c.RecoveryMaxReturns, err, tc.want)
			}
			c.RecoveryMaxReturns = -1
			if err = c.Validate(); err == nil || !strings.Contains(err.Error(), "RECOVERY_MAX_RETURNS") {
				t.Fatalf("Validate accepted negative limit: %v", err)
			}
		})
	}
}
