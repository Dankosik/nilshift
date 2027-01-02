package contract_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

func TestPublishedOperations(t *testing.T) {
	t.Parallel()
	contracts := map[string][]string{
		"examples/invitations": {
			"createInvitation POST /v1/invitations invitations.get invitations.create",
		},
		"tests/integration/booking": {
			"createReservation POST /v1/reservations booking.read booking.write",
			"getReservation GET /v1/reservations/{id} booking.read",
		},
		"tests/integration/booking/internal/ownerapi": {
			"listReservations GET /v1/reservations booking.read",
			"countReservations GET /v1/reservations/count booking.read",
		},
		"tests/integration/invitations": {
			"createInvitation POST /v1/invitations invitations.get invitations.create",
			"getInvitation GET /v1/invitations/{id} invitations.get",
		},
		"tests/integration/invitations/jobs": {
			"resendInvitation POST /v1/invitations/{id}/resends invitations.get invitations.create",
		},
		"tests/integration/attachments": {
			"createUpload POST /v1/tickets/{ticketID}/uploads attachments.access uploads.write",
			"getUpload GET /v1/uploads/{uploadID} attachments.access",
			"putUploadContent PUT /v1/uploads/{uploadID}/content attachments.access uploads.write",
			"confirmUpload POST /v1/uploads/{uploadID}/confirm attachments.access uploads.write",
			"downloadAttachment GET /v1/tickets/{ticketID}/attachments/{attachmentID}/content attachments.access",
		},
		"tests/integration/notes": {
			"getNote GET /v2/notes/{id} notes.read",
			"renameNote POST /v2/notes/{id}/rename notes.read notes.write",
		},
		"tests/integration/tickets": {
			"startTicketExport POST /v1/ticket-exports exports.read exports.create",
			"getTicketExport GET /v1/ticket-exports/{id} exports.read",
			"downloadTicketExport GET /v1/ticket-exports/{id}/file exports.read exports.download",
		},
		"tests/authentication/confirm": {"confirm POST /v1/confirm"},
	}
	for service, want := range contracts {
		t.Run(service, func(t *testing.T) {
			t.Parallel()
			data, err := os.ReadFile(filepath.Join("..", "..", service, "api", "openapi.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			var doc struct {
				Components struct {
					Schemes map[string]struct {
						Type, In, Name string
						URL            string `yaml:"openIdConnectUrl"`
					} `yaml:"securitySchemes"`
				}
				Paths map[string]map[string]struct {
					ID       string `yaml:"operationId"`
					Security []map[string][]string
				}
			}
			if err := yaml.Unmarshal(data, &doc); err != nil {
				t.Fatal(err)
			}
			name := "bearerAuth"
			if service == "tests/authentication/confirm" {
				name = "browserSession"
			}
			scheme := doc.Components.Schemes[name]
			if name == "browserSession" {
				if scheme.Type != "apiKey" || scheme.In != "cookie" || scheme.Name != "__Host-session" {
					t.Error("expected session cookie")
				}
			} else if scheme.Type != "openIdConnect" || !strings.HasPrefix(scheme.URL, "https://") {
				t.Error("access token scopes require OpenID Connect discovery")
			}
			var got []string
			for path, methods := range doc.Paths {
				for method, op := range methods {
					if len(op.Security) != 1 || len(op.Security[0]) != 1 || op.Security[0][name] == nil {
						t.Fatalf("missing explicit %s security requirement for %s", name, op.ID)
					}
					scopes := op.Security[0][name]
					got = append(got, strings.Join(append([]string{op.ID, strings.ToUpper(method), path}, scopes...), " "))
				}
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("got %q, want %q", got, want)
			}
		})
	}
}
