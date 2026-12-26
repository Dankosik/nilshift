//go:build integration

package adoption_test

import "testing"

func TestInvitationEnqueueRollbackAdoption(t *testing.T) {
	runInvitationTest(t, "TestCreateEnqueueRollback")
}
