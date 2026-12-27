//go:build integration

package adoption_test

import (
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestOrderedAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir, bin := t.TempDir(), t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	adoptiontest.CopyTreeSkipTests(t, root+"/internal/platform", dir+"/internal/platform", map[string]bool{"testdata": true})
	adoptiontest.CopyTreeSkip(t, "testdata/delivery", dir+"/delivery", nil)
	for _, name := range []string{"journal", "mileage"} {
		write(t, dir+"/delivery/"+name+"/cmd/migrate/migrations/00001_inbox.sql", read(t, dir+"/internal/platform/inbox/consume/schema.sql"))
	}
	for name, source := range map[string]string{
		"00003_ordered.sql":     "inbox/consume/ordered.sql",
		"00004_publication.sql": "inbox/orderedoutbox/continuation.sql",
		"00005_river.sql":       "jobs/migrate/schema.sql",
		"00006_repair.sql":      "inbox/consume/conflict_repair.sql",
	} {
		write(t, dir+"/delivery/mileage/cmd/migrate/migrations/"+name, read(t, dir+"/internal/platform/"+source))
	}
	rewriteProduct(t, dir)
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{name: "journal", pkg: "./delivery/journal/cmd/consume", forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"}},
		{name: "mileage", pkg: "./delivery/mileage/cmd/consume", reqMods: []string{"github.com/riverqueue/river"}, forbidMods: []string{"github.com/pressly/goose/v3"}},
	})
	cluster := pgtest.StartFrom(t, dir)
	for _, name := range []string{"journal", "mileage"} {
		base := dir + "/delivery/" + name
		cluster.Provision(t, base, name, "worker")
		output, err := cluster.Migration(t, base, name).CombinedOutput()
		if err != nil || string(output) != "applied=0\n" {
			t.Fatalf("%s migration repeat: %s %v", name, output, err)
		}
	}
	journal, mileage := adoptionAdmin(t, cluster, "journal"), adoptionAdmin(t, cluster, "mileage")
	server := broker.StartDelivery(t)
	start := func(name, role, durable string) *probe.Process {
		return startAdopted(t, dir, bin, name, hostProcConfig{}, map[string]any{
			"Postgres": cluster.Config(name + "_worker"), "JetStream": server.Config(role),
			"LogicalConsumer": name, "Durable": durable, "Generation": "first",
		})
	}
	audit := start("journal", broker.Subscriber, "AUDIT_MOVE")
	ordered := start("mileage", broker.Secondary, "SECOND_MOVE")
	producer, err := jetstream.Open(t.Context(), server.Config(broker.Publisher))
	check(t, err)
	defer producer.Conn.Close()
	move := event.Binding{Subject: "shipments.moved.v1", Source: "urn:shipping", Type: "shipping.move", Schema: "urn:shipping:distance"}
	send := func(revision, metres int64) {
		msg, err := move.EncodeProto(uuid.NewV7().String(), "tenant-one/trip-12", revision, time.Now(), wrapperspb.Int64(metres))
		check(t, err)
		_, err = producer.Publish(t.Context(), "SHIPMENTS", &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
		check(t, err)
	}
	send(2, 70)
	pgtest.AwaitSQLWhileRunning(t, mileage, ordered, 15*time.Second, 25*time.Millisecond, `SELECT
		EXISTS (SELECT FROM app.inbox_history WHERE status='pending' AND revision=2)
		AND NOT EXISTS (SELECT FROM app.inbox) AND NOT EXISTS (SELECT FROM app.river_job)`)
	send(1, 60)
	pgtest.AwaitSQLWhileRunning(t, journal, audit, 15*time.Second, 25*time.Millisecond, `SELECT
		to_regclass('app.river_job') IS NULL AND count(*)=2 AND sum(metres)=130 FROM app.moves`)
	pgtest.AwaitSQLWhileRunning(t, mileage, ordered, 15*time.Second, 25*time.Millisecond, `SELECT
		EXISTS (SELECT FROM app.trips WHERE entity='tenant-one/trip-12' AND metres=130 AND revision=2)
		AND (SELECT count(*)=2 AND bool_and(status='applied') FROM app.inbox_history)
		AND (SELECT count(*)=2 FROM app.river_job) AND (SELECT count(*)=2 FROM app.inbox)`)
	stopHostProc(t, audit, "journal")
	stopHostProc(t, ordered, "mileage")
}
