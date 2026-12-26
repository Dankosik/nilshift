//go:build integration

package adoption_test

import "testing"

func TestInvitationCreateConcurrentAdoption(t *testing.T) {
	runInvitationTest(t, "TestCreateConcurrent")
}

func TestInvitationCreateLostHTTPReplyAdoption(t *testing.T) {
	runInvitationTest(t, "TestCreateLostHTTPReply")
}

func TestInvitationCreateLostCommitReplyAdoption(t *testing.T) {
	runInvitationTest(t, "TestCreateLostCommitReply")
}

func TestInvitationCreateReplayAccessAdoption(t *testing.T) {
	runInvitationTest(t, "TestCreateReplayAccess")
}
