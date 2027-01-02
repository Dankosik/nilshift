package resend

import (
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	resendapi "github.com/resend/resend-go/v4"

	"example.com/backend/internal/platform/mail"
)

type delayedQuotaResponse string

func (name delayedQuotaResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	_ = req.Body.Close()
	time.Sleep(2 * time.Second)
	return &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{"Content-Type": {"application/json"}, "Retry-After": {"15"}},
		Body:       io.NopCloser(strings.NewReader(`{"name":"` + string(name) + `"}`)),
	}, nil
}

func TestQuotaReplyCrossesReset(t *testing.T) {
	for _, name := range []string{"daily_quota_exceeded", "monthly_quota_exceeded"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reset := time.Date(2000, time.February, 1, 0, 0, 0, 0, time.UTC)
				time.Sleep(time.Until(reset) - time.Second)
				httpClient := &http.Client{Transport: delayedQuotaResponse(name)}
				c := Client{sdk: resendapi.NewCustomClient(httpClient, "test"), from: "sender@example.test"}
				_, err := c.Send(t.Context(), mail.Message{DeliveryID: "one", To: "user@example.test", Subject: "Test", Text: "Hello"})
				limit, ok := errors.AsType[*mail.RateLimitError](err)
				if !ok || !limit.QuotaResetAt.Equal(reset) || limit.RetryAfter != 15*time.Second {
					t.Fatalf("quota reply %v, limit %+v, want reset at %v and 15s delay", err, limit, reset)
				}
			})
		})
	}
}

func TestQuotaResetUsesUTCCalendar(t *testing.T) {
	for _, tc := range []struct {
		now, daily, monthly string
	}{
		{"2024-02-28T23:59:59Z", "2024-02-29", "2024-03-01"},
		{"2024-03-01T01:00:00+02:00", "2024-03-01", "2024-03-01"},
		{"2026-12-31T23:59:59Z", "2027-01-01", "2027-01-01"},
		{"2027-01-01T00:00:00Z", "2027-01-02", "2027-02-01"},
	} {
		now, err := time.Parse(time.RFC3339, tc.now)
		if err != nil {
			t.Fatal(err)
		}
		for kind, want := range map[mail.LimitKind]string{mail.DailyQuota: tc.daily, mail.MonthlyQuota: tc.monthly} {
			if got := nextQuotaReset(now, kind).Format(time.RFC3339); got != want+"T00:00:00Z" {
				t.Errorf("reset for %v at %s = %s, want %s midnight UTC", kind, tc.now, got, want)
			}
		}
	}
}

func TestSendRejectsMissingDefaultFrom(t *testing.T) {
	t.Parallel()
	called := false
	httpClient := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		called = true
		_ = req.Body.Close()
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"id":"re_msg_1"}`)),
		}, nil
	})}
	c := Client{sdk: resendapi.NewCustomClient(httpClient, "test")}
	receipt, err := c.Send(t.Context(), mail.Message{
		DeliveryID: "one",
		To:         "user@example.test",
		Subject:    "Test",
		Text:       "Hello",
	})
	if !errors.Is(err, mail.ErrPermanent) || receipt != (mail.Receipt{}) || called {
		t.Fatalf("Send without From = (%+v, %v), called=%t, want ErrPermanent without HTTP call", receipt, err, called)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestParseRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now().UTC()
		for _, tc := range []struct {
			raw  string
			want time.Duration
		}{
			{"4", 4 * time.Second},
			{" 7200\t", 2 * time.Hour},
			{"9223372036", 9223372036 * time.Second},
			{"9223372037", math.MaxInt64},
			{"184467440737095516160", math.MaxInt64},
			{"184467440737095516160x", 0},
			{now.Add(2 * time.Hour).Format(http.TimeFormat), 2 * time.Hour},
			{now.Add(-time.Hour).Format(http.TimeFormat), 0},
			{"0", 0},
			{"-4", 0},
			{"+4", 0},
			{"invalid", 0},
			{"", 0},
		} {
			if got := parseRetryAfter(tc.raw); got != tc.want {
				t.Errorf("parseRetryAfter(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		}
	})
}
