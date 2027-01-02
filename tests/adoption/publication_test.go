//go:build integration

package adoption_test

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type productSpec struct {
	root          string
	module        string
	files         []string
	src           string
	dst           string
	beforeRewrite func(root, dir string)
	afterRewrite  func(root, dir string)
}

func prepareProduct(t *testing.T, spec productSpec) (string, string) {
	t.Helper()
	root, err := filepath.Abs(cmp.Or(spec.root, "../.."))
	check(t, err)
	dir := t.TempDir()
	for _, file := range append([]string{"LICENSE", "go.mod", "go.sum"}, spec.files...) {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform"), filepath.Join(dir, "internal", "platform"), map[string]bool{"testdata": true})
	if spec.src != "" {
		dst := dir
		if spec.dst != "" {
			dst = filepath.Join(dir, spec.dst)
		}
		adoptiontest.CopyTreeSkip(t, spec.src, dst, nil)
	}
	if spec.beforeRewrite != nil {
		spec.beforeRewrite(root, dir)
	}
	module := spec.module
	if module == "" {
		module = "example.org/acme"
	}
	rewriteProductModule(t, dir, module)
	if spec.afterRewrite != nil {
		spec.afterRewrite(root, dir)
	}
	assertNoTemplateReferences(t, dir)
	adoptiontest.Product(t, dir)
	return root, dir
}

func writeRoleConfigs(t *testing.T, cluster *pgtest.Cluster, owner, dir string, roles ...string) {
	t.Helper()
	for _, role := range roles {
		raw, err := json.Marshal(cluster.Config(owner + "_" + role))
		check(t, err)
		write(t, filepath.Join(dir, role+".json"), raw)
	}
}

func adoptionAdmin(t *testing.T, cluster *pgtest.Cluster, owner string) *pgx.Conn {
	t.Helper()
	db, err := pgx.Connect(t.Context(), cluster.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		check(t, db.Close(ctx))
	})
	return db
}

func startAdopted(t *testing.T, dir, binDir, name string, cfg hostProcConfig, settings map[string]any) *probe.Process {
	t.Helper()
	raw, err := json.Marshal(settings)
	check(t, err)
	path := filepath.Join(t.TempDir(), name+".yaml")
	check(t, os.WriteFile(path, raw, 0o600))
	cfg.dir, cfg.env = dir, []string{}
	return startHostProc(t, cfg, filepath.Join(binDir, name), "-f", path)
}

func consumeAndReplay(t *testing.T, brk *broker.Server, stream, durable string, start func() *probe.Process, verify func(), forbidden ...string) {
	t.Helper()
	ctx := t.Context()
	provisioner, err := jetstream.Open(ctx, brk.Config(broker.Provisioner))
	check(t, err)
	defer provisioner.Conn.Close()
	consumer, err := provisioner.JS.Consumer(ctx, stream, durable)
	check(t, err)
	for pass := range 2 {
		if pass == 1 {
			info, err := consumer.Info(ctx)
			check(t, err)
			check(t, provisioner.JS.DeleteConsumer(ctx, stream, durable))
			consumer, err = provisioner.JS.CreateConsumer(ctx, stream, info.Config)
			check(t, err)
		}
		sub := start()
		_, err = backoff.Retry(ctx, func() (bool, error) {
			if _, exited := sub.ExitCode(); exited {
				return false, backoff.Permanent(errors.New("subscriber exited before acknowledgement"))
			}
			info, err := consumer.Info(ctx)
			if err != nil {
				return false, backoff.Permanent(err)
			}
			if info.AckFloor.Stream != 1 || info.NumAckPending != 0 || info.NumPending != 0 {
				return false, errors.New("waiting for " + durable + " to acknowledge the retained event")
			}
			return true, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(15*time.Second))
		check(t, err)
		stopHostProc(t, sub, durable, forbidden...)
		verify()
	}
}
