#!/bin/bash
# Simulate a DDoS scenario: flood the fake metric endpoint
# so vmalert fires the SuspiciousInboundTraffic rule

NODE="node-1"
TENANT="00000000-0000-0000-0000-000000000001"
VM_URL="http://localhost:8428"

echo "🔥 Simulating DDoS spike on $NODE..."

# Push a metric that exceeds the threshold (>1GB/s inbound)
for i in $(seq 1 10); do
    curl -s -X POST "$VM_URL/api/v1/import/prometheus" \
      --data-binary "node_network_receive_bytes_total{instance=\"$NODE\",tenant_id=\"$TENANT\"} $((RANDOM * 1000000 + 1100000000)) $(date +%s%3N)"
    sleep 3
done

echo "✅ Metric spike sent — watch vmalert fire within 30s"
echo "   Monitor: http://localhost:8080/api/v1/incidents"
echo "   Grafana:  http://localhost:3000"
