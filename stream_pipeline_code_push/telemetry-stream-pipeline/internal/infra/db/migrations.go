package db

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// MigrateFS is the canonical interface migrations are loaded through.
// The app binary points it at the embed.FS exported by cmd/stream;
// integration tests pass a custom fs.FS that maps to the migrations
// directory at the repo root.
type MigrateFS interface {
	fs.FS
}

// Migrate applies all pending migrations from the given filesystem
// (rooted at "."). It opens a separate sql.DB handle from the pool
// because goose drives database/sql, then closes it. The pool itself
// is unaffected.
func Migrate(ctx context.Context, p *Pool, fsys MigrateFS, dir string) error {
	if p == nil || p.Pool == nil {
		return fmt.Errorf("db: nil pool")
	}
	// Use a fresh stdlib DB pointing at the same DSN so goose can drive it.
	stdConn := stdlib.OpenDBFromPool(p.Pool)
	if stdConn == nil {
		return fmt.Errorf("db: open stdlib handle from pool")
	}
	defer stdConn.Close()

	// embed.FS is a fs.FS; goose accepts it directly.
	goose.SetBaseFS(fsys)
	defer goose.SetBaseFS(nil)

	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("db: goose dialect: %w", err)
	}
	return goose.UpContext(ctx, stdConn, dir)
}

// MigrateOnSQL runs migrations through an existing *sql.DB. Used by
// the cmd/migrate tool which constructs its own DB without a pgxpool.
func MigrateOnSQL(ctx context.Context, db *sql.DB, fsys embed.FS, dir string) error {
	goose.SetBaseFS(fsys)
	defer goose.SetBaseFS(nil)
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.UpContext(ctx, db, dir)
}
