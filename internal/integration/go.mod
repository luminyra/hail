module github.com/luminyra/hail/internal/integration

go 1.27

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/luminyra/hail v0.0.0
	github.com/luminyra/resil v0.4.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/luminyra/conc v0.2.0 // indirect
	github.com/luminyra/errs v0.2.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/trans v0.4.0 // indirect
	github.com/luminyra/veto v0.2.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/luminyra/hail => ../..

// trans.Guard, and the veto it builds on, are not released yet; drop these
// with the releases that have them.
replace (
	github.com/luminyra/trans => ../../../trans
	github.com/luminyra/veto => ../../../veto
)
