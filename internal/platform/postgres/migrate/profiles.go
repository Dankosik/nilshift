package migrate

import (
	"fmt"
	"slices"
)

type schemaCheck struct {
	query        string
	requiredRole string
	missingRole  string
}

const (
	receiptCheck = iota
	sessionCheck
	inboxCheck
)

const missingAppRole = "receipts and sessions require app"

var schemaChecks = [...]schemaCheck{
	receiptCheck: {VerifyReceiptSQL, "app", missingAppRole},
	sessionCheck: {VerifySessionsSQL, "app", missingAppRole},
	inboxCheck:   {VerifyInboxSQL, "worker", "inbox requires worker"},
}

func WithReceiptVerification(o Options) Options {
	return o.withCheck(schemaChecks[receiptCheck])
}

func WithSessionVerification(o Options) Options {
	return o.withCheck(schemaChecks[sessionCheck])
}

func WithInboxVerification(o Options) Options {
	return o.withCheck(schemaChecks[inboxCheck])
}

func (o Options) withCheck(check schemaCheck) Options {
	o.Roles = slices.Clone(o.Roles)
	o.Extra = slices.Clone(o.Extra)
	o.SchemaVerifySQL = slices.Clone(o.SchemaVerifySQL)
	if !slices.Contains(o.SchemaVerifySQL, check.query) {
		o.SchemaVerifySQL = append(o.SchemaVerifySQL, check.query)
	}
	return o
}

func (o Options) validateProfile() error {
	for _, check := range schemaChecks {
		if !slices.Contains(o.Roles, check.requiredRole) && slices.Contains(o.SchemaVerifySQL, check.query) {
			return fmt.Errorf("%s: %w", check.missingRole, ErrSources)
		}
	}
	return validRoles(o.Roles, o.River != nil)
}
