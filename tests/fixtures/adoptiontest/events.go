package adoptiontest

import (
	"bytes"
	"os"
	"os/exec"
	"testing"

	"example.com/backend/dev/checknoskip/testevents"
)

type RequiredTest = testevents.RequiredTest

type GoTestResult = testevents.GoTestResult

type EventVerifier = testevents.EventVerifier

var (
	NewEventVerifier   = testevents.NewEventVerifier
	VerifyGoTestResult = testevents.VerifyGoTestResult
)

func RunGoTest(t *testing.T, dir string, args []string, required ...RequiredTest) {
	t.Helper()
	_ = RunGoTestResult(t, dir, args, required...)
}

func RunGoTestResult(t *testing.T, dir string, args []string, required ...RequiredTest) GoTestResult {
	t.Helper()
	cmdArgs := append([]string{"test", "-json"}, args...)
	cmd := exec.CommandContext(t.Context(), "go", cmdArgs...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GOWORK=off",
		"GOPROXY=off",
		"GOENV=off",
		"GOFLAGS=",
		"GOTOOLCHAIN=local",
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	result, verifyErr := VerifyGoTestResult(stdout.Bytes(), stderr.Bytes(), err, required...)
	if verifyErr != nil {
		t.Fatalf("go %v failed: %v", cmdArgs, verifyErr)
	}
	return result
}
