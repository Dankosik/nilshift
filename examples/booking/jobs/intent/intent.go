package intent

import "example.com/backend/internal/platform/mail"

func ConfirmationV1() mail.TemplateRef {
	return mail.TemplateRef{Name: "booking_confirmation", Version: 1}
}
