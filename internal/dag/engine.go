package dag

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lokesh2201013/oncallsentinal/internal/playbook"
)

type Incident struct {
	ID           uuid.UUID
	TenantID     uuid.UUID
	AffectedNode string
	BlastRadius  []string
	Severity     string
	CreatedAt    time.Time
}

type Engine struct {
	db       *pgxpool.Pool
	registry *playbook.Registry
}

func NewEngine(db *pgxpool.Pool, registry *playbook.Registry) *Engine {
	return &Engine{db: db, registry: registry}
}

// Instantiate creates all task rows for an incident.
// Root tasks (no dependencies) are inserted as READY; others as PENDING.
func (e *Engine) Instantiate(ctx context.Context, incident *Incident, pb *playbook.Playbook) error {
	// Build ID map: playbook task string ID → new UUID
	idMap := make(map[string]uuid.UUID, len(pb.Tasks))
	for _, t := range pb.Tasks {
		idMap[t.ID] = uuid.New()
	}

	tx, _ := e.db.Begin(ctx)
	defer tx.Rollback(ctx)

	// Set tenant context for RLS
	tx.Exec(ctx, "SET LOCAL app.tenant_id = $1", incident.TenantID)

	// Insert incident row
	tx.Exec(ctx, `INSERT INTO incidents (id, tenant_id, affected_node, blast_radius, playbook_name, severity, created_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		incident.ID, incident.TenantID, incident.AffectedNode,
		incident.BlastRadius, pb.Name, incident.Severity, time.Now())

	// Insert all tasks
	for _, t := range pb.Tasks {
		depUUIDs := make([]uuid.UUID, len(t.DependsOn))
		for i, dep := range t.DependsOn {
			depUUIDs[i] = idMap[dep]
		}
		status := "PENDING"
		if len(t.DependsOn) == 0 {
			status = "READY" // roots are immediately runnable
		}
		tx.Exec(ctx, `INSERT INTO tasks
            (id, incident_id, tenant_id, name, status, depends_on, payload, max_retries, created_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			idMap[t.ID], incident.ID, incident.TenantID,
			t.ID, status, depUUIDs,
			json.RawMessage(`{}`), t.MaxRetries, time.Now())
	}

	return tx.Commit(ctx)
}

// AdvanceDAG is called after a task reaches DONE.
// It finds downstream tasks whose ALL dependencies are now DONE and flips them to READY.
func (e *Engine) AdvanceDAG(ctx context.Context, completedTaskID uuid.UUID, tenantID uuid.UUID) error {
	tx, _ := e.db.Begin(ctx)
	defer tx.Rollback(ctx)
	tx.Exec(ctx, "SET LOCAL app.tenant_id = $1", tenantID)

	// Find tasks that depend on the completed task and are still PENDING
	rows, _ := tx.Query(ctx, `
        SELECT id, depends_on FROM tasks
        WHERE status = 'PENDING'
          AND $1 = ANY(depends_on)
    `, completedTaskID)

	for rows.Next() {
		var taskID uuid.UUID
		var deps []uuid.UUID
		rows.Scan(&taskID, &deps)

		// Check if ALL dependencies are DONE
		var doneCount int
		tx.QueryRow(ctx, `
            SELECT COUNT(*) FROM tasks
            WHERE id = ANY($1) AND status = 'DONE'
        `, deps).Scan(&doneCount)

		if doneCount == len(deps) {
			// All deps satisfied — promote to READY (trigger fires NOTIFY automatically)
			tx.Exec(ctx, `UPDATE tasks SET status = 'READY' WHERE id = $1`, taskID)
		}
	}
	return tx.Commit(ctx)
}
