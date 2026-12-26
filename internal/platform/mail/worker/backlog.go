package mailworker

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/mail"
)

type QuotaBacklog struct {
	Blocked        int64
	AtRisk         int64
	EarliestSendBy *time.Time
}

func (w *Worker) readQuotaBacklog(ctx context.Context) (daily, monthly QuotaBacklog, err error) {
	err = w.Pool.QueryRow(ctx, `WITH blocked AS (
		SELECT d.last_error_code AS reason, d.send_by,
			(d.send_by <= statement_timestamp() OR j.id IS NULL
				OR j.finalized_at IS NOT NULL OR j.scheduled_at >= d.send_by
				OR (j.metadata #>> '{output,quota_wake_at}')::timestamptz >= d.send_by) AS at_risk
		FROM app.mail_deliveries d
		LEFT JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.status='pending' AND d.last_error_code IN ($1,$2)
	)
	SELECT count(*) FILTER (WHERE reason=$1), count(*) FILTER (WHERE reason=$1 AND at_risk),
		min(send_by) FILTER (WHERE reason=$1),
		count(*) FILTER (WHERE reason=$2), count(*) FILTER (WHERE reason=$2 AND at_risk),
		min(send_by) FILTER (WHERE reason=$2)
	FROM blocked`, mail.ErrDailyQuota.Error(), mail.ErrMonthlyQuota.Error()).Scan(
		&daily.Blocked, &daily.AtRisk, &daily.EarliestSendBy,
		&monthly.Blocked, &monthly.AtRisk, &monthly.EarliestSendBy)
	return daily, monthly, err
}

func ObserveQuotaBacklog(read func(context.Context) (daily, monthly QuotaBacklog, err error)) (func(), error) {
	meter := otel.Meter("example.com/backend/internal/platform/mail/worker")
	blocked, err1 := meter.Int64ObservableGauge("mail_quota_blocked_deliveries")
	atRisk, err2 := meter.Int64ObservableGauge("mail_quota_at_risk_deliveries")
	earliest, err3 := meter.Int64ObservableGauge("mail_quota_earliest_send_by_timestamp_seconds")
	health, err4 := meter.Int64ObservableGauge("mail_quota_backlog_read_success")
	if err := errors.Join(err1, err2, err3, err4); err != nil {
		return nil, err
	}
	reg, err := meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		daily, monthly, err := read(ctx)
		if err != nil {
			obs.ObserveInt64(health, 0)
			return nil
		}
		obs.ObserveInt64(health, 1)
		record := func(kind string, backlog QuotaBacklog) {
			label := metric.WithAttributes(attribute.String("limit_kind", kind))
			obs.ObserveInt64(blocked, backlog.Blocked, label)
			obs.ObserveInt64(atRisk, backlog.AtRisk, label)
			if backlog.EarliestSendBy != nil {
				obs.ObserveInt64(earliest, backlog.EarliestSendBy.Unix(), label)
			}
		}
		record("daily_quota", daily)
		record("monthly_quota", monthly)
		return nil
	}, blocked, atRisk, earliest, health)
	if err != nil {
		return nil, err
	}
	return func() { _ = reg.Unregister() }, nil
}
