package cron

import (
	"testing"
	"time"
	_ "time/tzdata"
)

func TestMalformedSpec(t *testing.T) {
	for _, spec := range []string{
		", * * * *", "0,,2 * * * *", "0 * * * fri,", "*-5 * * * *",
		"?-x * * * *", "TZ=UTC", "CRON_TZ= * * * * *",
	} {
		if _, err := ParseStandard(spec); err == nil {
			t.Errorf("accepted malformed spec %q", spec)
		}
	}
}

func TestCalendarBoundaries(t *testing.T) {
	for _, tc := range []struct{ zone, spec, after, want string }{
		{"Africa/Cairo", "0 8 * * thu", "2026-04-23T08:00:00+02:00", "2026-04-30T08:00:00+03:00"},
		{"Africa/Cairo", "0 8 * * fri", "2026-04-23T08:00:00+02:00", "2026-04-24T08:00:00+03:00"},
		{"Australia/Lord_Howe", "0 8 * * *", "2026-10-03T08:00:00+10:30", "2026-10-04T08:00:00+11:00"},
		{"America/New_York", "30 1 * * *", "2026-11-01T01:30:00-04:00", "2026-11-01T01:30:00-05:00"},
		{"UTC", "0 0 29 2 *", "2096-02-29T00:00:00Z", "2104-02-29T00:00:00Z"},
	} {
		loc, err := time.LoadLocation(tc.zone)
		if err != nil {
			t.Fatal(err)
		}
		s, err := ParseStandard(tc.spec)
		if err != nil {
			t.Fatal(err)
		}
		after, err := time.Parse(time.RFC3339, tc.after)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.Next(after.In(loc)).Format(time.RFC3339); got != tc.want {
			t.Errorf("%s %s after %s: got %s, want %s", tc.zone, tc.spec, tc.after, got, tc.want)
		}
	}
}
