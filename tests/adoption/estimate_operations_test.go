//go:build integration

package adoption_test

import (
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestEstimateOperations(t *testing.T) {
	const pkg = "example.com/backend/estimates"
	dir := copyEstimates(t, "v3")
	required := []adoptiontest.RequiredTest{
		{Package: pkg, Test: "TestEstimates/approval/approval_and_read"},
		{Package: pkg, Test: "TestEstimates/approval/substitution_with_access"},
		{Package: pkg, Test: "TestEstimates/approval/substitution_after_revocation"},
		{Package: pkg, Test: "TestEstimates/approval/same_key"},
		{Package: pkg, Test: "TestEstimates/approval/distinct_keys"},
		{Package: pkg, Test: "TestEstimates/approval/caller_transaction"},
		{Package: pkg, Test: "TestEstimates/approval/host_stages_approval"},
		{Package: pkg, Test: "TestEstimates/approval/host_enqueue_failure"},
		{Package: pkg, Test: "TestEstimates/approval/lost_commit"},
		{Package: pkg, Test: "TestEstimates/approval/automatic_recovery"},
		{Package: pkg, Test: "TestEstimates/management"},
		{Package: pkg, Test: "TestEstimates/history"},
	}
	adoptiontest.RunGoTest(t, dir, []string{
		"-mod=readonly", "-tags=integration", "-race", "-count=1",
		"-run", "^TestEstimates$", "./estimates",
	}, required...)
}
