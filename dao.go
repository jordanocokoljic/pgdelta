package pgdelta

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type schemaMigration struct {
	Version     int64               `db:"version"`
	StartedAt   time.Time           `db:"started_at"`
	CompletedAt sql.Null[time.Time] `db:"completed_at"`
}

func ensureSchema(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, "create schema if not exists pgdelta"); err != nil {
		return fmt.Errorf("creating pgdelta schema: %w", err)
	}

	return nil
}

func ensureMigrationTable(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(
		ctx,
		`
		create table if not exists pgdelta.schema_migration (
			version bigint primary key check (version > 0),
			started_at timestamptz not null default now(),
			completed_at timestamptz
		)
		`,
	); err != nil {
		return fmt.Errorf("creating migration table: %w", err)
	}

	return nil
}

func getCurrentSchemaMigration(ctx context.Context, conn *pgx.Conn) (schemaMigration, error) {
	rows, _ := conn.Query(
		ctx,
		`
		select
			version,
			started_at,
			completed_at
		from pgdelta.schema_migration
		order by version desc
		limit 1
		`,
	)

	migration, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[schemaMigration])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return schemaMigration{
				Version:     0,
				StartedAt:   time.Time{},
				CompletedAt: sql.Null[time.Time]{Valid: true, V: time.Time{}},
			}, nil
		}

		return schemaMigration{}, fmt.Errorf("selecting schema migration: %w", err)
	}

	return migration, nil
}

func createDirtySchemaMigration(
	ctx context.Context, conn *pgx.Conn,
	version int64,
) error {
	if _, err := conn.Exec(
		ctx,
		`
		insert into pgdelta.schema_migration (version)
		values ($1)
		`,
		version,
	); err != nil {
		return fmt.Errorf("inserting schema migration: %w", err)
	}

	return nil
}

func markSchemaMigrationCompleted(
	ctx context.Context, conn *pgx.Conn,
	version int64,
) error {
	rows, _ := conn.Query(
		ctx,
		`
		update pgdelta.schema_migration
		set completed_at = now()
		where version = $1
		returning version
		`,
		version,
	)

	returned, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("updating schema migration: %w", err)
	}

	if returned != version {
		return fmt.Errorf("unexpected version %d marked as completed", returned)
	}

	return nil
}
