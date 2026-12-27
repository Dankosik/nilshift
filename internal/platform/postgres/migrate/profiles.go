package migrate

import (
	"fmt"
	"slices"
)

func WithReceiptVerification(o Options) Options {
	return o.withCheck(VerifyReceiptSQL)
}

func WithSessionVerification(o Options) Options {
	return o.withCheck(VerifySessionsSQL)
}

func WithInboxVerification(o Options) Options {
	return o.withCheck(VerifyInboxSQL)
}

func (o Options) withCheck(query string) Options {
	o.Roles = slices.Clone(o.Roles)
	o.Extra = slices.Clone(o.Extra)
	o.SchemaVerifySQL = slices.Clone(o.SchemaVerifySQL)
	if !slices.Contains(o.SchemaVerifySQL, query) {
		o.SchemaVerifySQL = append(o.SchemaVerifySQL, query)
	}
	return o
}

func (o Options) validateProfile() error {
	if !slices.Contains(o.Roles, "app") && (slices.Contains(o.SchemaVerifySQL, VerifyReceiptSQL) || slices.Contains(o.SchemaVerifySQL, VerifySessionsSQL)) {
		return fmt.Errorf("receipts and sessions require app: %w", ErrSources)
	}
	if !slices.Contains(o.Roles, "worker") && slices.Contains(o.SchemaVerifySQL, VerifyInboxSQL) {
		return fmt.Errorf("inbox requires worker: %w", ErrSources)
	}
	return validRoles(o.Roles, o.River != nil)
}
