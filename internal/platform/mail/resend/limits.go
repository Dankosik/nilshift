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

const (
	limitKindRate         = "rate"
	limitKindDailyQuota   = "daily_quota"
	limitKindMonthlyQuota = "monthly_quota"
	limitKindUnknown      = "unknown"

	maxRetryAfterSeconds = math.MaxInt64 / uint64(time.Second)
)

type limitMetrics struct {
	responses metric.Int64Counter
	delays    metric.Float64Histogram
}

var limitInstruments = otelmetric.Bind("example.com/backend/internal/platform/mail/resend", func(meter metric.Meter) (limitMetrics, error) {
	responses, countErr := meter.Int64Counter("mail_provider_limits_total")
	delays, delayErr := meter.Float64Histogram("mail_provider_retry_after_seconds",
		metric.WithExplicitBucketBoundaries(1, 2, 5, 10, 30, 60, 300, 900, 3600, 14400, 86400))
	return limitMetrics{responses: responses, delays: delays}, errors.Join(countErr, delayErr)
})

type rateLimitDecision struct {
	err   *mail.RateLimitError
	label string
	level slog.Level
}

func handleRateLimit(ctx context.Context, response *resendapi.RateLimitError, started time.Time) error {
	decision := classifyRateLimit(response, started)
	recordRateLimit(ctx, decision)
	return decision.err
}

func classifyRateLimit(response *resendapi.RateLimitError, started time.Time) rateLimitDecision {
	retryAfter := parseRetryAfter(response.RetryAfter)
	switch response.Name {
	case apiErrRateLimit:
		level := slog.LevelWarn
		if retryAfter > 0 {
			level = slog.LevelInfo
		}
		return rateLimitDecision{
			err:   &mail.RateLimitError{Kind: mail.RequestRate, RetryAfter: retryAfter},
			label: limitKindRate,
			level: level,
		}
	case apiErrDailyQuota:
		return rateLimitDecision{
			err: &mail.RateLimitError{
				Kind:         mail.DailyQuota,
				RetryAfter:   retryAfter,
				QuotaResetAt: nextQuotaReset(started, mail.DailyQuota),
			},
			label: limitKindDailyQuota,
			level: slog.LevelWarn,
		}
	case apiErrMonthlyQuota:
		return rateLimitDecision{
			err: &mail.RateLimitError{
				Kind:         mail.MonthlyQuota,
				RetryAfter:   retryAfter,
				QuotaResetAt: nextQuotaReset(started, mail.MonthlyQuota),
			},
			label: limitKindMonthlyQuota,
			level: slog.LevelWarn,
		}
	default:
		return rateLimitDecision{
			err:   &mail.RateLimitError{RetryAfter: retryAfter},
			label: limitKindUnknown,
			level: slog.LevelWarn,
		}
	}
}

func recordRateLimit(ctx context.Context, decision rateLimitDecision) {
	seconds := decision.err.RetryAfter.Seconds()
	slog.LogAttrs(ctx, decision.level, "mail provider limit",
		slog.String("provider", ProviderName),
		slog.String("limit_kind", decision.label),
		slog.Float64("retry_after_seconds", seconds),
	)
	instruments, err := limitInstruments()
	if err != nil {
		return
	}
	attrs := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("provider", ProviderName),
		attribute.String("limit_kind", decision.label),
	))
	instruments.responses.Add(ctx, 1, attrs)
	if seconds > 0 {
		instruments.delays.Record(ctx, seconds, attrs)
	}
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.Trim(raw, " \t")
	if raw == "" {
		return 0
	}
	if isASCIIDigits(raw) {
		secs, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || secs > maxRetryAfterSeconds {
			return math.MaxInt64
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		return max(0, time.Until(when))
	}
	return 0
}

func isASCIIDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

func nextQuotaReset(now time.Time, kind mail.LimitKind) time.Time {
	year, month, day := now.UTC().Date()
	if kind == mail.MonthlyQuota {
		return time.Date(year, month+1, 1, 0, 0, 0, 0, time.UTC)
	}
	return time.Date(year, month, day+1, 0, 0, 0, 0, time.UTC)
}
