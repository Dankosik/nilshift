//go:build integration

package adoption_test

import (
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestEstimateOperations(t *testing.T) {
	dir := copyEstimates(t, "v1")
	const pkg = "example.com/backend/estimates"
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-tags=integration", "-race", "-count=1", "./estimates"},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestApproval/approval_and_read"},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestApproval/same_key"},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestApproval/distinct_keys"},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestApproval/caller_transaction"},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestApproval/lost_commit"})
}
