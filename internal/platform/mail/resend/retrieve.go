package resend

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/url"

	resendapi "github.com/resend/resend-go/v4"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
)

type Email struct {
	Recipient  string `json:"-"`
	DeliveryID string
	LastEvent  string
}

func (Email) String() string { return "[redacted]" }

func (Email) GoString() string { return "resend.Email{[redacted]}" }

func (Email) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (c *Client) Retrieve(ctx context.Context, id string) (Email, error) {
	if c == nil || c.sdk == nil || !strict.CleanBounded(id, 256) || url.PathEscape(id) != id {
		return Email{}, mail.ErrPermanent
	}
	req, err := c.sdk.NewRequest(ctx, http.MethodGet, "emails/"+id, nil)
	if err != nil {
		return Email{}, mail.ErrPermanent
	}
	var body bytes.Buffer
	if _, err := c.sdk.Perform(req, &body); err != nil { //nolint:bodyclose // Perform closes the body before returning.
		return Email{}, classifyError(ctx, err)
	}
	var data resendapi.Email
	if json.Unmarshal(body.Bytes(), &data) != nil || data.Object != "email" || data.Id != id ||
		len(data.To) != 1 || len(data.Cc) != 0 || len(data.Bcc) != 0 || !strict.ValidBareEmail(data.To[0]) {
		return Email{}, mail.ErrPermanent
	}
	email := Email{Recipient: data.To[0], LastEvent: data.LastEvent}
	for _, tag := range data.Tags {
		if tag.Name == mail.DeliveryIDTag {
			if email.DeliveryID != "" || !strict.ValidUUID(tag.Value) {
				return Email{}, mail.ErrPermanent
			}
			email.DeliveryID = tag.Value
		}
	}
	return email, nil
}
