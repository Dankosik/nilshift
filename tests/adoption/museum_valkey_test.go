//go:build integration

package adoption_test

import (
	"context"
	"os/exec"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

func (m *museumLab) startCache(t *testing.T, addr string) {
	t.Helper()
	id := docker(t, "create", "--publish", addr+":6380", "--user", "999:1000", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only",
		"--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--memory", "128m", "--mount", bind(m.bin+"/valkey", "/server"),
		"--mount", bind(m.dir+"/deploy/valkey.conf", "/valkey.conf"), "--entrypoint", "valkey-server", probe.ValkeyImage, "/valkey.conf", "--bind", "0.0.0.0")
	if !idPattern.MatchString(id) {
		t.Fatal("missing Valkey container")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 20*time.Second)
		defer cancel()
		if err := exec.CommandContext(ctx, "docker", "rm", "-fv", id).Run(); err != nil {
			t.Errorf("remove Valkey container: %v", err)
		}
	})
	docker(t, "start", id)
}
