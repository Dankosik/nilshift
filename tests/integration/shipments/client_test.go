//go:build integration

package shipments_test

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/shipments/internal/api"
)

func shipmentRequest(t *testing.T, url, token, key, description string) *http.Request {
	t.Helper()
	body, err := json.Marshal(api.CreateShipmentJSONRequestBody{Description: description})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/shipments", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+strings.ToUpper(key)+`"`)
	return req
}

func createShipment(t *testing.T, client *http.Client, url, token, key, description string, want int) string {
	t.Helper()
	resp := probe.SendWith(client, shipmentRequest(t, url, token, key, description), 4096)
	check(t, resp.Err)
	if want != http.StatusCreated {
		codes := map[int]string{403: "forbidden", 422: "idempotency_payload_mismatch"}
		probe.CheckDelegationProblem(t, resp.Status, resp.Header, resp.Body, want, codes[want], description, key)
		return ""
	}
	var created api.Created
	if resp.Status != want || json.Unmarshal(resp.Body, &created) != nil || !strict.ValidUUID(created.ID) || resp.Header.Get("Location") != "/v1/shipments/"+created.ID {
		t.Fatalf("shipment returned HTTP %d with invalid creation receipt", resp.Status)
	}
	return created.ID
}

func checkShipment(t *testing.T, client *http.Client, url, token, id, description string) {
	t.Helper()
	for path, want := range map[string]int{"/v1/shipments": 405, "/v1/shipments/" + id: 200} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s HTTP %d, want %d, read error %v", path, resp.StatusCode, want, err)
		}
		if want == 405 {
			if resp.Header.Get("Allow") != "POST" {
				t.Fatalf("collection allows %q", resp.Header.Get("Allow"))
			}
			continue
		}
		var shipment api.Shipment
		if json.Unmarshal(data, &shipment) != nil || shipment.ID != id || shipment.Description != description {
			t.Fatal("verified shipment not returned")
		}
	}
}
