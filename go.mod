module github.com/luminyra/hail

go 1.27

// v0.9.0: it stopped retrying misconfigured endpoints and DingTalk signing failures, contrary to the documented behavior; use v0.9.1 or later.
retract v0.9.0

require (
	github.com/luminyra/errs v0.2.0
	github.com/luminyra/resil v0.7.0
	github.com/luminyra/trans v0.7.0
)

require (
	github.com/luminyra/conc v0.4.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
)
