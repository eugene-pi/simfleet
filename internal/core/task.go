package core

import "time"

type Task struct {
	JobID        JobID
	ExperimentID ExperimentID
	Runner       string // "crossing" | "slowcrossing" | "stt"
	Idx          int
	Seed         int64 // Derived from ExperimentID and Idx
	Params       map[string]ParamValue
	InputRef     string
	WorkDir      string
}

type Profile struct {
	// Timeout aborts a run that is clearly broken.
	Timeout time.Duration

	// Expected P99 of a successful run: long enough to cover real
	// spread, short enough to exclude outliers. Deployment turns it into
	// scaling and shutdown parameters.
	P99 time.Duration

	Deterministic bool // reproducable or not
}
