package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lokesh2201013/oncallsentinal/internal/dag"
)

type Task struct {
	ID         uuid.UUID
	IncidentID uuid.UUID
	TenantID   uuid.UUID
	Name       string
	Status     string
	DependsOn  []uuid.UUID
	Payload    json.RawMessage
	RetryCount int
	MaxRetries int
}

type HandlerFunc func(ctx context.Context, task *Task) error

type Pool struct {
	db         *pgxpool.Pool
	dagEngine  *dag.Engine
	handlers   map[string]HandlerFunc
	tenantID   uuid.UUID
	workerID   string
	numWorkers int
}

func NewPool(db *pgxpool.Pool, dagEngine *dag.Engine, tenantID uuid.UUID, workerID string, numWorkers int) *Pool {
	return &Pool{
		db:         db,
		dagEngine:  dagEngine,
		handlers:   make(map[string]HandlerFunc),
		tenantID:   tenantID,
		workerID:   workerID,
		numWorkers: numWorkers,
	}
}

func (p *Pool) Register(name string, h HandlerFunc) {
	p.handlers[name] = h
}

func (p *Pool) Run(ctx context.Context) error {
	// One dedicated connection for LISTEN
	listenConn, err := p.db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer listenConn.Release()
	listenConn.Exec(ctx, "LISTEN tasks_ready")

	// Drain any tasks that were READY before we started
	p.drainReady(ctx)

	// Block on notifications, dispatch on wake
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			notif, err := listenConn.Conn().WaitForNotification(ctx)
			if err != nil {
				continue
			}

			// payload is "tenantID:taskID" — quick sanity check
			parts := strings.SplitN(notif.Payload, ":", 2)
			if parts[0] != p.tenantID.String() {
				continue
			}

			// dispatch to a worker goroutine from the pool
			go p.executeOne(ctx)
		}
	}
}

func (p *Pool) drainReady(ctx context.Context) {
	// Simple loop to pull existing tasks
	for i := 0; i < p.numWorkers; i++ {
		go p.executeOne(ctx)
	}
}

func (p *Pool) executeOne(ctx context.Context) {
	conn, err := p.db.Acquire(ctx)
	if err != nil {
		return
	}
	defer conn.Release()

	// RLS: set the tenant so this connection only sees its tasks
	conn.Exec(ctx, "SET app.tenant_id = $1", p.tenantID)

	var task Task
	err = conn.QueryRow(ctx, `
        WITH grabbed AS (
            SELECT id, incident_id, name, payload, max_retries, retry_count
            FROM tasks
            WHERE status = 'READY'
              AND scheduled_at <= NOW()
            ORDER BY scheduled_at ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE tasks t
        SET status = 'RUNNING', started_at = NOW(), worker_id = $1
        FROM grabbed
        WHERE t.id = grabbed.id
        RETURNING t.id, t.incident_id, t.name, t.payload, t.max_retries, t.retry_count
    `, p.workerID).Scan(
		&task.ID, &task.IncidentID, &task.Name,
		&task.Payload, &task.MaxRetries, &task.RetryCount,
	)
	if err != nil {
		return // another worker got it or none ready
	}

	task.TenantID = p.tenantID

	// Log task start
	p.audit(ctx, conn, &task, "TASK_STARTED", nil)

	// Dispatch to the registered handler
	handler, ok := p.handlers[task.Name]
	if !ok {
		p.failTask(ctx, conn, &task, fmt.Errorf("no handler for task: %s", task.Name))
		return
	}

	taskCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	if err := handler(taskCtx, &task); err != nil {
		// Retry logic
		if task.RetryCount < task.MaxRetries {
			backoff := time.Duration(math.Pow(2, float64(task.RetryCount))) * 10 * time.Second
			conn.Exec(ctx, `
                UPDATE tasks
                SET status = 'READY', retry_count = retry_count + 1,
                    scheduled_at = NOW() + $1, worker_id = NULL
                WHERE id = $2
            `, backoff, task.ID)
		} else {
			p.failTask(ctx, conn, &task, err)
		}
		return
	}

	// Mark DONE, write audit, then advance the DAG
	conn.Exec(ctx, `UPDATE tasks SET status = 'DONE', finished_at = NOW() WHERE id = $1`, task.ID)
	p.audit(ctx, conn, &task, "TASK_DONE", nil)
	p.dagEngine.AdvanceDAG(ctx, task.ID, p.tenantID)
}

func (p *Pool) failTask(ctx context.Context, conn interface{ Exec(context.Context, string, ...any) (any, error) }, task *Task, err error) {
	conn.Exec(ctx, `UPDATE tasks SET status = 'FAILED', error_msg = $1 WHERE id = $2`, err.Error(), task.ID)
	p.audit(ctx, conn, task, "TASK_FAILED", map[string]string{"error": err.Error()})
}

func (p *Pool) audit(ctx context.Context, conn interface{ Exec(context.Context, string, ...any) (any, error) }, task *Task, event string, detail any) {
	b, _ := json.Marshal(detail)
	conn.Exec(ctx, `
        INSERT INTO audit_log (tenant_id, incident_id, task_id, event_type, details, worker_id)
        VALUES ($1, $2, $3, $4, $5, $6)
    `, p.tenantID, task.IncidentID, task.ID, event, b, p.workerID)
}
