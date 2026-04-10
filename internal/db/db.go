package db

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DB represents our database wrapper singleton.
type DB struct {
	pool *pgxpool.Pool
}

var (
	instance *DB
	once     sync.Once
)

// GetInstance creates or returns the singleton DB instance using the provided connection string.
func GetInstance(ctx context.Context, connString string) (*DB, error) {
	var err error
	once.Do(func() {
		config, parseErr := pgxpool.ParseConfig(connString)
		if parseErr != nil {
			err = fmt.Errorf("unable to parse connection config: %w", parseErr)
			return
		}

		// Advanced connection pooling capabilities
		config.MaxConns = 15
		config.MinConns = 2
		config.MaxConnLifetime = time.Hour
		config.MaxConnIdleTime = 30 * time.Minute

		pool, poolErr := pgxpool.NewWithConfig(ctx, config)
		if poolErr != nil {
			err = fmt.Errorf("unable to create database pool: %w", poolErr)
			return
		}

		// Ping to ensure the connection works
		if pingErr := pool.Ping(ctx); pingErr != nil {
			err = fmt.Errorf("unable to ping the database: %w", pingErr)
			return
		}

		instance = &DB{pool: pool}
	})

	return instance, err
}

// Query combines execute and select into a single function.
// It executes the SQL and returns both the column labels and the resulting rows.
// Works for DML (INSERT/UPDATE/DELETE) as well as DQL (SELECT).
func (db *DB) Query(ctx context.Context, sql string, args ...any) ([]string, [][]any, error) {
	if db.pool == nil {
		return nil, nil, fmt.Errorf("database pool is not initialized")
	}

	rows, err := db.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("query execution failed: %w", err)
	}
	defer rows.Close()

	// Extract column names
	var columns []string
	for _, field := range rows.FieldDescriptions() {
		columns = append(columns, string(field.Name))
	}

	// Extract all row values
	var data [][]any
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return columns, data, fmt.Errorf("failed fetching row values: %w", err)
		}
		data = append(data, values)
	}

	if err := rows.Err(); err != nil {
		return columns, data, fmt.Errorf("rows iteration error: %w", err)
	}

	return columns, data, nil
}
