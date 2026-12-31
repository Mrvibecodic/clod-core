package xhttp

import (
	"testing"
	"time"
)

func TestBrowserVersionsAreOut(t *testing.T) {
	day := func(month time.Month, day int) time.Time {
		year := 2026
		if month < time.September {
			year = 2027
		}
		return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
	}
	for _, tc := range []struct {
		name     string
		first    int
		released time.Time
		now      time.Time
		out      int
	}{
		{"Chrome", 153, day(time.September, 8), day(time.September, 8), 153},
		{"Chrome", 153, day(time.September, 8), day(time.September, 22), 154},
		{"Chrome", 153, day(time.September, 8), day(time.December, 31), 159},
		{"Firefox", 155, day(time.September, 1), day(time.September, 29), 157},
		{"Firefox", 155, day(time.September, 1), day(time.December, 31), 162},
		{"Firefox", 155, day(time.September, 1), day(time.January, 26), 164},
	} {
		fresh, old := twoWeekVersion(tc.first, tc.released, tc.now, 0), twoWeekVersion(tc.first, tc.released, tc.now, 1)
		if fresh > tc.out || fresh < tc.out-1 || old < tc.first || old < fresh-3 {
			t.Errorf("%s on %s: from %d to %d, out %d", tc.name, tc.now.Format(time.DateOnly), old, fresh, tc.out)
		}
	}
	if got := twoWeekVersion(153, day(time.September, 8), time.Unix(0, 0), 0); got != 153 {
		t.Errorf("without a clock: %d", got)
	}
}
