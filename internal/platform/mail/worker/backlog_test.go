package mailworker_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestUnreadableQuotaBacklogDoesNotReportEmpty(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	stop, err := mailworker.ObserveQuotaBacklog(func(context.Context) (mailworker.QuotaBacklog, mailworker.QuotaBacklog, error) {
		return mailworker.QuotaBacklog{}, mailworker.QuotaBacklog{}, errors.New("unavailable")
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	metrics := oteltest.CollectMetrics(t, reader)
	health, ok := metrics["mail_quota_backlog_read_success"].Data.(metricdata.Gauge[int64])
	if !ok || len(health.DataPoints) != 1 || health.DataPoints[0].Value != 0 {
		t.Fatal("expected a failed backlog observation")
	}
	for _, name := range []string{"mail_quota_blocked_deliveries", "mail_quota_at_risk_deliveries", "mail_quota_earliest_send_by_timestamp_seconds"} {
		if _, ok := metrics[name]; ok {
			t.Fatalf("unexpected %s after failed read", name)
		}
	}
}
