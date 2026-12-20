package cron

import "time"

// SpecSchedule specifies a duty cycle (to the second granularity), based on a
// traditional crontab specification. It is computed initially and stored as bit sets.
type SpecSchedule struct {
	Second, Minute, Hour, Dom, Month, Dow uint64

	// Override location for this schedule.
	Location *time.Location
}

// bounds provides a range of acceptable values (plus a map of name to value).
type bounds struct {
	min, max uint
	names    map[string]uint
}

// The bounds for each field.
var (
	seconds = bounds{0, 59, nil}
	minutes = bounds{0, 59, nil}
	hours   = bounds{0, 23, nil}
	dom     = bounds{1, 31, nil}
	months  = bounds{1, 12, map[string]uint{
		"jan": 1,
		"feb": 2,
		"mar": 3,
		"apr": 4,
		"may": 5,
		"jun": 6,
		"jul": 7,
		"aug": 8,
		"sep": 9,
		"oct": 10,
		"nov": 11,
		"dec": 12,
	}}
	dow = bounds{0, 6, map[string]uint{
		"sun": 0,
		"mon": 1,
		"tue": 2,
		"wed": 3,
		"thu": 4,
		"fri": 5,
		"sat": 6,
	}}
)

const (
	// Set the top bit if a star was included in the expression.
	starBit = 1 << 63
)

// Next returns the first matching instant strictly after the given time.
// A leap-day schedule may span eight years across a non-leap century.
func (s *SpecSchedule) Next(after time.Time) time.Time {
	loc := s.Location
	if loc == time.Local {
		loc = after.Location()
	}
	t := after.In(loc).Truncate(time.Second).Add(time.Second)
	lastYear := t.Year() + 8
	for t.Year() <= lastYear {
		hour, minute, second := t.Clock()
		var skip int
		switch {
		case s.Month&(1<<t.Month()) == 0 || !dayMatches(s, t):
			skip = (24-hour)*3600 - minute*60 - second
		case s.Hour&(1<<hour) == 0:
			skip = (60-minute)*60 - second
		case s.Minute&(1<<minute) == 0:
			skip = 60 - second
		case s.Second&(1<<second) == 0:
			skip = 1
		default:
			return t.In(after.Location())
		}

		// Local clock arithmetic holds only until the next offset change.
		// Recheck every field there, including on midnight and half-hour shifts.
		next := t.Add(time.Duration(skip) * time.Second)
		if _, end := t.ZoneBounds(); end.After(t) && end.Before(next) {
			next = end
		}
		t = next
	}
	return time.Time{}
}

// dayMatches returns true if the schedule's day-of-week and day-of-month
// restrictions are satisfied by the given time.
func dayMatches(s *SpecSchedule, t time.Time) bool {
	var (
		domMatch bool = 1<<uint(t.Day())&s.Dom > 0
		dowMatch bool = 1<<uint(t.Weekday())&s.Dow > 0
	)
	if s.Dom&starBit > 0 || s.Dow&starBit > 0 {
		return domMatch && dowMatch
	}
	return domMatch || dowMatch
}
