package pgdelta

import (
	"context"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

func Setup(ctx context.Context, conn *pgx.Conn) error {
	if err := ensureSchema(ctx, conn); err != nil {
		return fmt.Errorf("ensuring pgdelta schema: %w", err)
	}

	if err := ensureMigrationTable(ctx, conn); err != nil {
		return fmt.Errorf("ensuring migration table: %w", err)
	}

	return nil
}

func Up(ctx context.Context, conn *pgx.Conn, schemaFS fs.FS) error {
	migration, err := getCurrentSchemaMigration(ctx, conn)
	if err != nil {
		return fmt.Errorf("getting current schema migration: %w", err)
	}

	if !migration.CompletedAt.Valid {
		return fmt.Errorf(
			"last applied migration (v%d) left database dirty",
			migration.Version,
		)
	}

	filenameByVersion := make(map[int64]string)
	err = fs.WalkDir(schemaFS, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() {
			if path == "." {
				return nil
			}

			return fs.SkipDir
		}

		prefix, _, ok := strings.Cut(path, ".")
		if !ok {
			return nil
		}

		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return nil
		}

		if version > migration.Version {
			filenameByVersion[version] = path
		}

		return nil
	})

	if err != nil {
		return fmt.Errorf("walking migration directory: %w", err)
	}

	versions := slices.Collect(maps.Keys(filenameByVersion))
	slices.Sort(versions)

	for _, version := range versions {
		file, err := fs.ReadFile(schemaFS, filenameByVersion[version])
		if err != nil {
			return fmt.Errorf("reading migration file: %w", err)
		}

		if err := createDirtySchemaMigration(ctx, conn, version); err != nil {
			return fmt.Errorf("creating dirty schema migration: %w", err)
		}

		if _, err := conn.Exec(ctx, string(file)); err != nil {
			return fmt.Errorf("applying migration: %w", err)
		}

		if err := markSchemaMigrationCompleted(ctx, conn, version); err != nil {
			return fmt.Errorf("marking schema migration completed: %w", err)
		}
	}

	return nil
}

func Matches(ctx context.Context, conn *pgx.Conn, schemaFS fs.FS) (bool, error) {
	migration, err := getCurrentSchemaMigration(ctx, conn)
	if err != nil {
		return false, fmt.Errorf("getting current schema migration: %w", err)
	}

	if !migration.CompletedAt.Valid {
		return false, fmt.Errorf(
			"last applied migration (v%d) left database dirty",
			migration.Version,
		)
	}

	greatest := int64(0)
	err = fs.WalkDir(schemaFS, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() {
			if path == "." {
				return nil
			}

			return fs.SkipDir
		}

		prefix, _, ok := strings.Cut(path, ".")
		if !ok {
			return nil
		}

		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return nil
		}

		if version > greatest {
			greatest = version
		}

		return nil
	})

	if err != nil {
		return false, fmt.Errorf("walking migration directory: %w", err)
	}

	return greatest == migration.Version, nil
}
