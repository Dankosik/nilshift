package logic_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestDirectCalculation(t *testing.T) {
	list := exec.CommandContext(t.Context(), "go", "list", "-deps", ".")
	out, err := list.Output()
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(strings.Fields(string(out)), "net") {
		t.Fatal("direct calculation imports the network stack")
	}
}
