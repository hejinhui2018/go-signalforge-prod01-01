package store

import "time"

// timehelpers.go centralizes the time alias and zero value used across the
// store package. Keeping them in one file avoids re-declaring the alias in each
// repository file and keeps imports tidy.

// stdTime is time.Time, aliased so repository method signatures read as domain
// types rather than the stdlib name.
type stdTime = time.Time

// zeroTime is the zero value of time.Time, used when a retry schedule should be
// cleared (e.g. on dead-lettering).
var zeroTime time.Time
