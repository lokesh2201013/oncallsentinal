package main

import (
	"context"
	"fmt"
	"log"
	"time"
	"github.com/lokesh2201013/oncallsentinal/internal/db"
)

func main() {
	fmt.Println("Oncall Sentinel is starting up...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Update this connection string with your actual Postgres credentials and host
	connString := "postgres://user:password@localhost:5432/dbname"

	fmt.Println("Initializing database connection...")
	database, err := db.GetInstance(ctx, connString)
	if err != nil {
		log.Fatalf("Failed to connect to the database: %v\n", err)
	}
	fmt.Println("Database connection pool initialized successfully.")

	// Let's test the combined Query method
	sqlQuery := "SELECT 1 as number, 'test connection' as message;"
	fmt.Printf("Running query: %s\n", sqlQuery)

	columns, rows, err := database.Query(ctx, sqlQuery)
	if err != nil {
		log.Fatalf("Query execution failed: %v", err)
	}

	fmt.Printf("Columns: %v\n", columns)
	for i, row := range rows {
		fmt.Printf("Row %d: %v\n", i, row)
	}
}
