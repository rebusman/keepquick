//go:build !integration

//nolint:testpackage // formatForMIME — внутренняя функция маппинга; проверяется в пакете адаптера.
package postgres

import "testing"

func TestFormatForMIMEFallback(t *testing.T) {
	cases := []struct {
		name       string
		mime       string
		sourceName string
		want       string
	}{
		{"canonical ogg", "audio/ogg", "meeting", "ogg"},
		{"opus container", "audio/opus", "voice", "ogg"},
		{"alternative wav", "audio/x-wav", "meeting", "wav"},
		{"generic mime with mp3 name", "application/octet-stream", "meeting.mp3", "mp3"},
		{"empty mime with ogg name", "", "standup.ogg", "ogg"},
		{"generic mime without name", "application/octet-stream", "", ""},
		{"upper case extension", "application/octet-stream", "Recording.MP3", "mp3"},
		{"generic mime wrong extension", "application/octet-stream", "notes.txt", "txt"},
		{"canonical m4a", "audio/mp4", "meeting", "m4a"},
		{"plain text", "text/plain", "notes", "txt"},
		{"unknown mime with unknown name", "video/mp4", "clip", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatForMIME(tc.mime, tc.sourceName); got != tc.want {
				t.Fatalf("formatForMIME(%q, %q) = %q, want %q", tc.mime, tc.sourceName, got, tc.want)
			}
		})
	}
}
