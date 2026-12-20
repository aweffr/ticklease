// Package cron contains ticklease's internal subset of robfig/cron v3.0.1.
// See README.md for the source, changes and license.
package cron

import "time"

// Schedule computes the next activation strictly after the given instant.
type Schedule interface {
	Next(time.Time) time.Time
}
