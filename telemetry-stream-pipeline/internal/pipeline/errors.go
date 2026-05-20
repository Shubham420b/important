package pipeline

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// Class is the error classification surfaced to the middleware. Every
// error returned by Parse or Process is mapped to one of these by
// Classify(). The middleware decides what to do based on the class.
type Class int

const (
	// ClassUnknown is the default; treated as Transient by middleware.
	ClassUnknown Class = iota

	// ClassTransient: the operation should be retried with backoff
	// (e.g. DB serialization failure, broker connection drop). After
	// MaxAttempts, escalates to Permanent.
	ClassTransient

	// ClassPermanent: the operation will never succeed (e.g. parse
	// error, unique-constraint violation that's actually a duplicate).
	// Routed to DLQ; offset committed.
	ClassPermanent

	// ClassSkip: the operation completed but was a no-op (e.g.
	// out-of-order message that's already been processed). Offset
	// committed, no DLQ.
	ClassSkip
)

// String for log/metric attributes.
func (c Class) String() string {
	switch c {
	case ClassTransient:
		return "transient"
	case ClassPermanent:
		return "permanent"
	case ClassSkip:
		return "skip"
	default:
		return "unknown"
	}
}

// classifiedError is the typed error wrapper. Code marks an error as
// belonging to a specific class via Wrap(class, err) or use the
// sentinel constructors (Transient, Permanent, Skip).
type classifiedError struct {
	class Class
	err   error
}

func (e *classifiedError) Error() string { return e.err.Error() }
func (e *classifiedError) Unwrap() error { return e.err }
func (e *classifiedError) Class() Class  { return e.class }

// Wrap classifies err as `class`. Returns nil when err is nil.
func Wrap(class Class, err error) error {
	if err == nil {
		return nil
	}
	return &classifiedError{class: class, err: err}
}

// Transient is shorthand for Wrap(ClassTransient, err).
func Transient(err error) error { return Wrap(ClassTransient, err) }

// Permanent is shorthand for Wrap(ClassPermanent, err).
func Permanent(err error) error { return Wrap(ClassPermanent, err) }

// Skip is shorthand for Wrap(ClassSkip, err). The err is informational
// only — it's returned but never escalated.
func Skip(err error) error { return Wrap(ClassSkip, err) }

// Classify resolves err to a class. Resolution order:
//
//  1. Explicit wrapper from Wrap/Transient/Permanent/Skip wins.
//  2. Postgres errors with permanent SQLSTATE classes (22 data
//     exception, 23 integrity violation, 42 syntax/access) are
//     ClassPermanent — retrying won't help, so DLQ on first try.
//  3. Everything else is ClassUnknown, treated as transient by the
//     middleware (retry-then-escalate). The transient-vs-permanent
//     decision for low-level pgx errors lives in db.IsTransient,
//     which the retry helper invokes; this function is the
//     pipeline-layer view.
func Classify(err error) Class {
	if err == nil {
		return ClassUnknown
	}
	var ce *classifiedError
	if errors.As(err, &ce) {
		return ce.class
	}
	if isPermanentSQL(err) {
		return ClassPermanent
	}
	return ClassUnknown
}

// isPermanentSQL reports whether err is a Postgres error whose
// SQLSTATE belongs to a class that retrying cannot fix.
//
//	class 22 — data exception (e.g. 22P02 invalid_text_representation,
//	            22001 string_data_right_truncation, 22003 numeric overflow)
//	class 23 — integrity constraint violation (unique, foreign key,
//	            not-null, check)
//	class 42 — syntax error / access rule (typos, missing tables,
//	            column type mismatches like 42804)
//
// Other classes (08 conn, 40 transaction, 53 resource, 57 operator
// intervention) stay unclassified so the middleware treats them as
// transient and the retry path engages.
func isPermanentSQL(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	if len(pgErr.Code) < 2 {
		return false
	}
	switch pgErr.Code[:2] {
	case "22", "23", "42":
		return true
	}
	return false
}
