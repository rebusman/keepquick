//nolint:testpackage // domain-тесты используют только стандартную библиотеку.
package domain

import (
	"strings"
	"testing"
)

// runeLen считает длину текста в рунах.
func runeLen(s string) int { return len([]rune(s)) }

// requireSplitInvariants проверяет общие свойства деления: конкатенация равна исходному тексту без хвоста из пробелов,
// части непусты и не длиннее лимита.
func requireSplitInvariants(t *testing.T, text string, limit int, parts []string) {
	t.Helper()
	joined := strings.Join(parts, "")
	if !strings.HasPrefix(text, joined) || strings.TrimSpace(text[len(joined):]) != "" {
		t.Fatalf("limit %d: concatenation %q != original %q", limit, joined, text)
	}
	for i, part := range parts {
		if part == "" {
			t.Fatalf("limit %d: part %d is empty", limit, i)
		}
		if runeLen(part) > limit {
			t.Fatalf("limit %d: part %d length %d exceeds the limit", limit, i, runeLen(part))
		}
	}
}

func TestSplitTranscriptTable(t *testing.T) {
	tests := []struct {
		name  string
		text  string
		limit int
		want  []string
	}{
		{"empty text", "", 10, nil},
		{"text fits limit", "короткий текст", 20, []string{"короткий текст"}},
		{"exactly limit", "abcdefgh", 8, []string{"abcdefgh"}},
		{"limit plus one with space", "abcd efgh", 8, []string{"abcd efg", "h"}},
		{"no spaces splits at rune boundary", "йцукенгшщзхъ", 5, []string{"йцуке", "нгшщз", "хъ"}},
		{"multiple parts", "aa bb cc dd ee ff", 5, []string{"aa bb", " cc d", "d ee ", "ff"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := SplitTranscript(tt.text, tt.limit)
			if len(got) == 0 && len(tt.want) == 0 {
				return
			}
			requireSplitInvariants(t, tt.text, tt.limit, got)
			if tt.want != nil && strings.Join(got, "\x00") != strings.Join(tt.want, "\x00") {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSplitTranscriptMultibyteRunes(t *testing.T) {
	text := strings.Repeat("б", 25)
	parts := SplitTranscript(text, 10)
	if strings.Join(parts, "") != text {
		t.Fatalf("concatenation changed the text")
	}
	for i, part := range parts {
		if part == "" || runeLen(part) > 10 {
			t.Fatalf("part %d = %q invalid", i, part)
		}
	}
	wantCount := 3
	if len(parts) != wantCount {
		t.Fatalf("got %d parts, want %d", len(parts), wantCount)
	}

	mixed := "Д discuss 🚀🚀🚀 завтра 📌 план"
	for _, part := range SplitTranscript(mixed, 7) {
		if strings.HasSuffix(part, "�") || strings.Contains(part, "\x00") {
			t.Fatalf("rune broken in part %q", part)
		}
	}
	if strings.Join(SplitTranscript(mixed, 7), "") != mixed {
		t.Fatal("concatenation of mixed text changed it")
	}
}

func TestSplitTranscriptProperties(t *testing.T) {
	texts := []string{
		strings.Repeat("слово ", 500),
		strings.Repeat("й", 1001),
		"начало " + strings.Repeat("x", 300) + " хвост",
		strings.Repeat("🚀", 100),
		strings.Repeat("a b ", 250),
	}
	for _, text := range texts {
		for _, limit := range []int{1, 2, 3, 7, 10, 50} {
			parts := SplitTranscript(text, limit)
			requireSplitInvariants(t, text, limit, parts)
			for i := range len(parts) - 1 {
				if !strings.HasSuffix(parts[i], " ") && runeLen(parts[i]) != limit {
					t.Fatalf("limit %d: boundary %d not at space and part length %d != limit",
						limit, i, runeLen(parts[i]))
				}
			}
		}
	}
}

func TestSplitTranscriptSpaceInTailWindow(t *testing.T) {
	text := "один два три четыре"
	parts := SplitTranscript(text, 10)
	requireSplitInvariants(t, text, 10, parts)
	if strings.Join(parts, "") != text {
		t.Fatalf("concatenation changed the text: %q", strings.Join(parts, ""))
	}
	if len(parts) != 2 {
		t.Fatalf("expected two parts, got %q", parts)
	}
	if !strings.HasSuffix(parts[0], " ") || parts[0] != "один два " {
		t.Fatalf("boundary must be right after the space in the tail window, got %q", parts[0])
	}
	if parts[1] != "три четыре" {
		t.Fatalf("second part must start at a word boundary, got %q", parts[1])
	}

	noTail := "ab cdefghij"
	parts = SplitTranscript(noTail, 10)
	requireSplitInvariants(t, noTail, 10, parts)
	if len(parts) != 2 || parts[0] != "ab cdefghi" || parts[1] != "j" {
		t.Fatalf("space outside tail window must not split: %q", parts)
	}
	if strings.HasSuffix(parts[0], " ") {
		t.Fatalf("boundary without a tail space must fall exactly on the limit, got %q", parts[0])
	}
}

func TestSplitTranscriptDropsWhitespaceOnlyTail(t *testing.T) {
	for _, tc := range []struct {
		name  string
		text  string
		limit int
		want  []string
	}{
		{"single space after full part", "abcdef ", 6, []string{"abcdef"}},
		{"several trailing spaces", "abcdef   \n", 6, []string{"abcdef"}},
		{"tail after a boundary space", "abc def  \t", 4, []string{"abc ", "def "}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := SplitTranscript(tc.text, tc.limit)
			requireSplitInvariants(t, tc.text, tc.limit, got)
			if strings.Join(got, "\x00") != strings.Join(tc.want, "\x00") {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			for i, part := range got {
				if strings.TrimSpace(part) == "" {
					t.Fatalf("part %d is whitespace-only: %q", i, part)
				}
			}
		})
	}
}
