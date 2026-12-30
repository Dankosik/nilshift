package resendhook

import (
	"errors"

	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
)

type Source struct {
	SourceID          string            `yaml:"SourceID"`
	RecipientKeyFiles map[string]string `yaml:"RecipientKeyFiles"`
}

func (c Source) Open() (*Recipients, error) {
	keys := make(map[string][]byte, len(c.RecipientKeyFiles))
	for version, path := range c.RecipientKeyFiles {
		key, err := secretfile.Read(path)
		if err != nil {
			return nil, recipientKeyFileError{cause: err}
		}
		keys[version] = []byte(key)
	}
	return NewRecipients(c.SourceID, keys)
}

type recipientKeyFileError struct {
	cause error
}

func (e recipientKeyFileError) Error() string { return e.cause.Error() }

func (e recipientKeyFileError) Unwrap() error { return e.cause }

func SourceConfigError(err error, component configerr.ComponentError) error {
	if file, ok := errors.AsType[recipientKeyFileError](err); ok {
		return component.File("Source.RecipientKeyFiles", file.cause, secretfile.ErrInvalid)
	}
	return component.Field("Source", configerr.Invalid)
}
