package agent

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/mem"
	"github.com/shirou/gopsutil/v3/net"
)

type Collector struct {
	vmURL    string
	neo4jDrv neo4j.DriverWithContext
	nodeID   string
	tenantID string
	peerIDs  []string
}

func NewCollector(vmURL string, neo4jDrv neo4j.DriverWithContext, nodeID, tenantID string, peerIDs []string) *Collector {
	return &Collector{
		vmURL:    vmURL,
		neo4jDrv: neo4jDrv,
		nodeID:   nodeID,
		tenantID: tenantID,
		peerIDs:  peerIDs,
	}
}

func (c *Collector) Run(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.pushMetricsToVM(ctx)
			c.reportTopology(ctx)
		case <-ctx.Done():
			return
		}
	}
}

// pushMetricsToVM gathers system metrics and pushes them to VictoriaMetrics via the Prometheus push format.
func (c *Collector) pushMetricsToVM(ctx context.Context) {
	var metricsBuf bytes.Buffer
	timestamp := time.Now().UnixMilli()

	// Gather Memory
	v, err := mem.VirtualMemory()
	if err == nil {
		metricsBuf.WriteString(fmt.Sprintf("node_memory_used_bytes{instance=\"%s\",tenant_id=\"%s\"} %d %d\n", c.nodeID, c.tenantID, v.Used, timestamp))
	}

	// Gather CPU
	cpuPercents, err := cpu.Percent(0, false)
	if err == nil && len(cpuPercents) > 0 {
		metricsBuf.WriteString(fmt.Sprintf("node_cpu_usage_percent{instance=\"%s\",tenant_id=\"%s\"} %f %d\n", c.nodeID, c.tenantID, cpuPercents[0], timestamp))
	}

	// Gather Network I/O (Crucial to feed the DDoS anomaly threshold rule)
	netIO, err := net.IOCounters(false)
	if err == nil && len(netIO) > 0 {
		metricsBuf.WriteString(fmt.Sprintf("node_network_receive_bytes_total{instance=\"%s\",tenant_id=\"%s\"} %d %d\n", c.nodeID, c.tenantID, netIO[0].BytesRecv, timestamp))
	}

	if metricsBuf.Len() == 0 {
		return
	}

	// Push securely via HTTP POST
	req, err := http.NewRequestWithContext(ctx, "POST", c.vmURL+"/api/v1/import/prometheus", &metricsBuf)
	if err != nil {
		fmt.Printf("[Agent/TSDB] Error creating VictoriaMetrics upload request: %v\n", err)
		return
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Printf("[Agent/TSDB] Cannot push to VictoriaMetrics: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("[Agent/TSDB] Pushed metrics for node %s\n", c.nodeID)
}

// reportTopology updates the continuous active topology for Neo4j blast radius maps
func (c *Collector) reportTopology(ctx context.Context) {
	session := c.neo4jDrv.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite})
	defer session.Close(ctx)

	_, err := session.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
		// Update our own heartbeat footprint and assign TenantID securely
		query := `
		MERGE (n:Node {id: $nodeID}) 
		SET n.tenantID = $tenantID, n.lastSeen = timestamp()
		`
		params := map[string]any{
			"nodeID":   c.nodeID,
			"tenantID": c.tenantID,
		}
		
		if _, err := tx.Run(ctx, query, params); err != nil {
			return nil, err
		}

		// Rebuild active DEPENDS_ON relationship vectors
		for _, peer := range c.peerIDs {
			edgeQuery := `
			MATCH (n:Node {id: $nodeID})
			MERGE (m:Node {id: $peerID})
			ON CREATE SET m.tenantID = $tenantID
			MERGE (n)-[:DEPENDS_ON {latencyP99: $latency}]->(m)
			`
			edgeParams := map[string]any{
				"nodeID":   c.nodeID,
				"peerID":   peer,
				"tenantID": c.tenantID,
				"latency":  5, // Mocked 5ms interconnect latency for default peers
			}
			if _, err := tx.Run(ctx, edgeQuery, edgeParams); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})

	if err != nil {
		fmt.Printf("[Agent/Graph] Error plotting topology edge in Neo4j: %v\n", err)
	} else {
		fmt.Printf("[Agent/Graph] Topology updated for node %s\n", c.nodeID)
	}
}
