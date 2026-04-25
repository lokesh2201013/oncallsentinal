package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/lokesh2201013/oncallsentinal/internal/worker"
	"github.com/slack-go/slack"
)

func RerouteTrafficHandler(ctx context.Context, task *worker.Task) error {
	var payload struct {
		NodeID   string `json:"node_id"`
		TenantID string `json:"tenant_id"`
	}
	json.Unmarshal(task.Payload, &payload)

	fmt.Printf("Rerouting traffic from node %s for tenant %s\n", payload.NodeID, payload.TenantID)
	// Simulate load balancer drain implementation
	time.Sleep(1 * time.Second)
	return nil
}

func FirewallBlockHandler(ctx context.Context, task *worker.Task) error {
	var payload struct {
		AttackerIPs []string `json:"attacker_ips"`
		NodeID      string   `json:"node_id"`
	}
	json.Unmarshal(task.Payload, &payload)

	fmt.Printf("Blocking IPs %v on firewall for node %s\n", payload.AttackerIPs, payload.NodeID)
	// Simulate Firewall block
	time.Sleep(1 * time.Second)
	return nil
}

func SpinReplacementHandler(ctx context.Context, task *worker.Task) error {
	fmt.Println("Spinning up replacement node via Kubernetes API or EC2...")
	time.Sleep(3 * time.Second)
	return nil
}

func SlackNotifyHandler(ctx context.Context, task *worker.Task) error {
	var payload struct {
		IncidentID   string   `json:"incident_id"`
		AffectedNode string   `json:"affected_node"`
		BlastRadius  []string `json:"blast_radius"`
		Severity     string   `json:"severity"`
	}
	json.Unmarshal(task.Payload, &payload)

	msg := slack.BlockMessage{
		Blocks: []slack.Block{
			slack.NewHeaderBlock(slack.NewTextBlockObject("plain_text",
				fmt.Sprintf("✅ Incident auto-remediated [%s]", payload.Severity), false, false)),
			slack.NewSectionBlock(slack.NewTextBlockObject("mrkdwn",
				fmt.Sprintf("*Node:* `%s`\n*Blast radius:* %d services\n*Incident ID:* `%s`",
					payload.AffectedNode, len(payload.BlastRadius), payload.IncidentID),
				false, false), nil, nil),
			slack.NewSectionBlock(slack.NewTextBlockObject("mrkdwn",
				"*Steps completed:*\n✅ Traffic rerouted\n✅ Attacker IPs blocked\n✅ Replacement node online",
				false, false), nil, nil),
			slack.NewDividerBlock(),
			slack.NewSectionBlock(slack.NewTextBlockObject("mrkdwn",
				"_Auto-resolved by DARTE · review audit trail when convenient_",
				false, false), nil, nil),
		},
	}

	botToken := os.Getenv("SLACK_BOT_TOKEN")
	if botToken == "" {
		fmt.Printf("Skipping real Slack notification, no SLACK_BOT_TOKEN. Mock payload: %v\n", payload)
		return nil
	}
	client := slack.New(botToken)
	_, _, err := client.PostMessageContext(ctx, os.Getenv("SLACK_ONCALL_CHANNEL"),
		slack.MsgOptionBlocks(msg.Blocks...))
	return err
}
