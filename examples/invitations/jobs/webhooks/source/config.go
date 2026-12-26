package source

import (
	"errors"

	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
)

type Config struct {
	SourceID          string            `yaml:"SourceID"`
	RecipientKeyFiles map[string]string `yaml:"RecipientKeyFiles"`
}

func (c Config) Open() (*resendhook.Recipients, error) {
	keys := make(map[string][]byte, len(c.RecipientKeyFiles))
	for version, path := range c.RecipientKeyFiles {
		key, err := secretfile.Read(path)
		if err != nil {
			return nil, recipientKeyFileError{cause: err, reason: configerr.FileReason(err, secretfile.ErrInvalid)}
		}
		keys[version] = []byte(key)
	}
	return resendhook.NewRecipients(c.SourceID, keys)
}

type recipientKeyFileError struct {
	cause  error
	reason configerr.Reason
}

func (e recipientKeyFileError) Error() string { return e.cause.Error() }

func (e recipientKeyFileError) Unwrap() error { return e.cause }

func RecipientKeyFileConfigError(err error, component configerr.ComponentError) error {
	file, ok := errors.AsType[recipientKeyFileError](err)
	if !ok {
		return nil
	}
	return component.Field("Source.RecipientKeyFiles", file.reason)
}
