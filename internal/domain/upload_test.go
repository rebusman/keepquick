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

func TestValidateContentRejectsEmpty(t *testing.T) {
	for _, format := range []string{"ogg", "mp3", "m4a", "wav", "txt"} {
		if err := ValidateContent(format, nil); !errors.Is(err, ErrEmptyRecording) {
			t.Fatalf("ValidateContent(%q, empty) = %v, want ErrEmptyRecording", format, err)
		}
	}
}

func TestValidateContentRejectsSignatureMismatch(t *testing.T) {
	text := []byte("произвольный текст, а не аудиоконтейнер")
	cases := []struct {
		name   string
		format string
		head   []byte
	}{
		{"text as mp3", "mp3", text},
		{"text as ogg", "ogg", text},
		{"text as wav", "wav", text},
		{"text as m4a", "m4a", text},
		{"ogg header in mp3", "mp3", []byte("OggS\x00\x02mock")},
		{"misplaced WAVE", "wav", []byte("RIFFWAVE1234")}, {"misplaced ftyp", "m4a", []byte("ftypM4A ")},
		{"riff without wave", "wav", []byte("RIFFxxxxAVI data")},
		{"truncated mp3 frame", "mp3", []byte{0xFF}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateContent(tc.format, tc.head); !errors.Is(err, ErrContentMismatch) {
				t.Fatalf("ValidateContent(%q, %q) = %v, want ErrContentMismatch",
					tc.format, tc.head, err)
			}
		})
	}
}

func TestValidateContentAcceptsFormatSignatures(t *testing.T) {
	cases := []struct {
		name   string
		format string
		head   []byte
	}{
		{"ogg page", "ogg", []byte("OggS\x00\x02rest of stream")},
		{"mp3 id3 tag", "mp3", []byte("ID3\x04\x00tag data")},
		{"mp3 frame sync", "mp3", []byte{0xFF, 0xFB, 0x90, 0x00}},
		{"wav minimum", "wav", []byte("RIFF1234WAVE")},
		{"m4a minimum", "m4a", []byte("1234ftyp")},
		{"wav riff", "wav", []byte("RIFF\x24\x00\x00\x00WAVEfmt ")},
		{"m4a ftyp", "m4a", []byte{0x00, 0x00, 0x00, 0x20, 'f', 't', 'y', 'p', 'M', '4', 'A', ' '}},
		{"txt any content", "txt", []byte("транскрипция образца")},
		{"txt single byte", "txt", []byte("x")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateContent(tc.format, tc.head); err != nil {
				t.Fatalf("ValidateContent(%q, %q) = %v, want nil", tc.format, tc.head, err)
			}
		})
	}
}
