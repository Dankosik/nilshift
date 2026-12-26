package source

import (
	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/internal/platform/secretfile"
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
			return nil, err
		}
		keys[version] = []byte(key)
	}
	return resendhook.NewRecipients(c.SourceID, keys)
}
