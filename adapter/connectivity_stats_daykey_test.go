//go:build !cmfa

package adapter

import (
	"testing"
	"time"
)

func TestIsValidDesktopDayKeyMatchesTimeParse(t *testing.T) {
	cases := []string{
		"",
		"2026-01-01",
		"2024-02-29",
		"2025-02-29",
		"2000-02-29",
		"1900-02-29",
		"2026-00-10",
		"2026-13-01",
		"2026-04-31",
		"2026-04-30",
		"2026-1-01",
		"2026-01-1",
		"2026/01/01",
		"2026-01-0a",
		"abcd-01-01",
		"2026-01-010",
	}
	for _, key := range cases {
		_, err := time.Parse("2006-01-02", key)
		want := err == nil
		got := isValidDesktopDayKey(key)
		if got != want {
			t.Fatalf("isValidDesktopDayKey(%q) = %v, want %v (time.Parse err=%v)", key, got, want, err)
		}
	}
}
