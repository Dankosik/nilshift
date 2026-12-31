package rollout_test

import (
	"encoding/json/v2"
	"os"
	"testing"

	"example.com/backend/estimates"
)

func TestRetainedNotice(t *testing.T) {
	raw, err := os.ReadFile("pending.json")
	if err != nil {
		t.Fatal(err)
	}
	var retained struct {
		Approval estimates.Confirmation `json:"approval"`
		Job      struct {
			Kind  string           `json:"kind"`
			Queue string           `json:"queue"`
			Args  estimates.Notice `json:"args"`
		} `json:"job"`
	}
	if err := json.Unmarshal(raw, &retained); err != nil {
		t.Fatal(err)
	}
	job := retained.Job
	if job.Args.Kind() != job.Kind || job.Args.InsertOpts().Queue != job.Queue ||
		job.Args.Number <= 0 || job.Args.Number != retained.Approval.Number || retained.Approval.AmountMinor != 72500 {
		t.Fatal("the current reader cannot recover the original notice and approval")
	}
}
