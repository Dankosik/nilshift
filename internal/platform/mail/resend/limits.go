package resend

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	resendapi "github.com/resend/resend-go/v4"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/telemetry/otelmetric"
)

type limitMetrics struct {
	responses metric.Int64Counter
	delays    metric.Float64Histogram
}

var limits = otelmetric.Bind("example.com/backend/internal/platform/mail/resend", func(meter metric.Meter) (limitMetrics, error) {
	responses, countErr := meter.Int64Counter("mail_provider_limits_total")
	delays, delayErr := meter.Float64Histogram("mail_provider_retry_after_seconds",
		metric.WithExplicitBucketBoundaries(1, 2, 5, 10, 30, 60, 300, 900, 3600, 14400, 86400))
	return limitMetrics{responses: responses, delays: delays}, errors.Join(countErr, delayErr)
})

func providerLimit(ctx context.Context, response *resendapi.RateLimitError, started time.Time) error {
	limit := &mail.RateLimitError{RetryAfter: parseRetryAfter(response.RetryAfter)}
	label := "unknown"
	level := slog.LevelWarn
	switch response.Name {
	case "rate_limit_exceeded":
		limit.Kind, label = mail.RequestRate, "rate"
		if limit.RetryAfter > 0 {
			level = slog.LevelInfo
		}
	case "daily_quota_exceeded":
		limit.Kind, label = mail.DailyQuota, "daily_quota"
		limit.QuotaResetAt = nextQuotaReset(started, mail.DailyQuota)
	case "monthly_quota_exceeded":
		limit.Kind, label = mail.MonthlyQuota, "monthly_quota"
		limit.QuotaResetAt = nextQuotaReset(started, mail.MonthlyQuota)
	}
	seconds := limit.RetryAfter.Seconds()
	slog.LogAttrs(ctx, level, "mail provider limit",
		slog.String("provider", ProviderName), slog.String("limit_kind", label), slog.Float64("retry_after_seconds", seconds))
	if instruments, err := limits(); err == nil {
		attrs := metric.WithAttributeSet(attribute.NewSet(attribute.String("provider", ProviderName), attribute.String("limit_kind", label)))
		instruments.responses.Add(ctx, 1, attrs)
		if seconds > 0 {
			instruments.delays.Record(ctx, seconds, attrs)
		}
	}
	return limit
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.Trim(raw, " \t")
	if raw == "" {
		return 0
	}
	if strings.Trim(raw, "0123456789") == "" {
		secs, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || secs > math.MaxInt64/uint64(time.Second) {
			return math.MaxInt64
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		return max(0, time.Until(when))
	}
	return 0
}

func nextQuotaReset(now time.Time, kind mail.LimitKind) time.Time {
	year, month, day := now.UTC().Date()
	if kind == mail.MonthlyQuota {
		return time.Date(year, month+1, 1, 0, 0, 0, 0, time.UTC)
	}
	return time.Date(year, month, day+1, 0, 0, 0, 0, time.UTC)
}
