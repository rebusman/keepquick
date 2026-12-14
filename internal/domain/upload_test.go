//nolint:testpackage // depguard domain разрешает только stdlib: внешний тест импортировал бы домен.
package domain

import (
	"errors"
	"testing"
)

const maxBytes = 20 << 20

func TestUploadPolicyValidate(t *testing.T) {
	policy := NewUploadPolicy([]string{"ogg", "mp3", "m4a", "wav"}, maxBytes)

	cases := []struct {
		name         string
		format       string
		declaredSize int64
		wantErr      error
	}{
		{"ogg voice unknown size", "ogg", 0, nil},
		{"mp3", "mp3", 1024, nil},
		{"m4a", "m4a", 1024, nil},
		{"wav", "wav", 1024, nil},
		{"size at limit", "ogg", maxBytes, nil},
		{"size over limit", "ogg", maxBytes + 1, ErrFileTooLarge},
		{"unsupported txt", "txt", 0, ErrUnsupportedFormat},
		{"unsupported avi", "avi", 0, ErrUnsupportedFormat},
		{"empty format", "", 0, ErrUnsupportedFormat},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := policy.Validate(tc.format, tc.declaredSize)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Validate(%q, %d) = %v, want %v", tc.format, tc.declaredSize, err, tc.wantErr)
			}
		})
	}
}

func TestUploadPolicyCustomFormats(t *testing.T) {
	policy := NewUploadPolicy([]string{"ogg", "txt"}, maxBytes)
	if err := policy.Validate("txt", 0); err != nil {
		t.Fatalf("txt should be allowed when configured: %v", err)
	}
	if err := policy.Validate("mp3", 0); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("mp3 should be rejected when not configured: %v", err)
	}
	if policy.MaxSizeBytes() != maxBytes {
		t.Fatalf("MaxSizeBytes = %d, want %d", policy.MaxSizeBytes(), maxBytes)
	}
}
