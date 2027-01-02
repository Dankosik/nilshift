package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/integration/attachments/internal/objectkey"
)

type transfer struct {
	Source      s3store.Config `yaml:"Source"`
	Destination s3store.Config `yaml:"Destination"`
}

func copyObjects(ctx context.Context, path string) error {
	cfg, err := service.Load[transfer](path)
	if err != nil {
		return fmt.Errorf("config: %T", err)
	}
	if cfg.Source.Bucket == cfg.Destination.Bucket {
		return s3store.ErrConfig
	}
	source, err := s3store.New(cfg.Source)
	if err != nil {
		return fmt.Errorf("source: %T", err)
	}
	defer source.CloseIdleConnections()
	target, err := s3store.New(cfg.Destination)
	if err != nil {
		return fmt.Errorf("destination: %T", err)
	}
	defer target.CloseIdleConnections()
	open, stop := context.WithTimeout(ctx, 10*time.Second)
	pool, err := postgres.NewMigrationPool(open, "attachments", postgres.Config{
		Database: "attachments", User: "attachments_migrator", MaxConns: 1,
		Address: os.Getenv("DATA_ADDRESS"), PasswordFile: os.Getenv("DATA_PASSWORD_FILE"), CAFile: os.Getenv("DATA_CA_FILE"),
	})
	stop()
	if err != nil {
		return fmt.Errorf("database: %T", err)
	}
	defer pool.Close()
	var after string
	for {
		var key, version string
		var size int64
		var digest []byte
		query, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := pool.QueryRow(query, `SELECT object_key,version_id,expected_size,expected_sha256
    FROM app.attachment_upload WHERE state IN ('verified','confirmed') AND object_key>$1
    ORDER BY object_key LIMIT 1`, after).Scan(&key, &version, &size, &digest)
		cancel()
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lookup: %T", err)
		}
		if !strings.HasPrefix(key, objectkey.Prefix) || !fs.ValidPath(key) || version == "" || version == "null" || size < 1 || size > 1<<20 || len(digest) != sha256.Size {
			return s3store.ErrInvalid
		}
		expected := s3store.Object{Key: key, Size: size, SHA256: [sha256.Size]byte(digest)}
		data, err := source.ReadVersionVerified(ctx, expected, version, 1<<20)
		if errors.Is(err, s3store.ErrIntegrity) {
			return errors.New("source_integrity")
		}
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		obj, err := target.PutVerified(ctx, key, data)
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}
		if _, err := target.ReadVerified(ctx, obj, size); err != nil {
			return fmt.Errorf("verify: %w", err)
		}
		after = key
	}
}
