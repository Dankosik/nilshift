//go:build integration

package adoption_test

import (
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestEstimateOperations(t *testing.T) {
	const pkg = "example.com/backend/estimates"
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			dir := copyEstimates(t, version)
			required := []adoptiontest.RequiredTest{
				{Package: pkg, Test: "TestApproval/approval_and_read"},
				{Package: pkg, Test: "TestApproval/substitution_with_access"},
				{Package: pkg, Test: "TestApproval/substitution_after_revocation"},
				{Package: pkg, Test: "TestApproval/same_key"},
				{Package: pkg, Test: "TestApproval/distinct_keys"},
				{Package: pkg, Test: "TestApproval/caller_transaction"},
				{Package: pkg, Test: "TestApproval/host_stages_approval"},
				{Package: pkg, Test: "TestApproval/host_enqueue_failure"},
				{Package: pkg, Test: "TestApproval/lost_commit"},
				{Package: pkg, Test: "TestApproval/automatic_recovery"},
			}
			if version == "v2" {
				required = append(required, adoptiontest.RequiredTest{Package: pkg, Test: "TestManagement"})
			}
			adoptiontest.RunGoTest(t, dir, []string{
				"-mod=readonly", "-tags=integration", "-race", "-count=1",
				"-run", "^(TestApproval|TestManagement)$", "./estimates",
			}, required...)
		})
	}
}
