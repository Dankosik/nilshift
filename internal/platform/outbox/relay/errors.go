package relay

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrMissing     reasonError = "publication_missing"
	ErrMismatch    reasonError = "publication_mismatch"
	ErrRead        reasonError = "publication_read"
	ErrUnavailable reasonError = "publication_unavailable"
	ErrRejected    reasonError = "publication_rejected"
	ErrUnconfirmed reasonError = "publication_unconfirmed"
)
