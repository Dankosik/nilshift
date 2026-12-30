//go:build integration

package adoption_test

import (
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestIndependentDeliveryAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir, bin := t.TempDir(), t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", "dev/migrations.sh"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	adoptiontest.CopyTreeSkipTests(t, root+"/internal/platform", dir+"/internal/platform", map[string]bool{"testdata": true})
	adoptiontest.CopyTreeSkip(t, "testdata/delivery", dir+"/delivery", nil)
	for _, name := range []string{"journal", "mileage"} {
		run(t, dir, "bash", "dev/migrations.sh", "add", "delivery/"+name+"/cmd/migrate/migrations", "inbox")
	}
	rewriteProduct(t, dir)
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{name: "journal", pkg: "./delivery/journal/cmd/consume", forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"}},
		{name: "mileage", pkg: "./delivery/mileage/cmd/consume", forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"}},
	})
	cluster := pgtest.StartFrom(t, dir)
	for _, name := range []string{"journal", "mileage"} {
		base := dir + "/delivery/" + name
		database := cluster.Provision(t, base)
		if database.Worker.User != name+"_worker" || database.App.User != "" || database.Webhook.User != "" {
			t.Fatalf("%s: unexpected subscriber roles", name)
		}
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
	counter := start("mileage", broker.Secondary, "SECOND_MOVE")
	producer, err := jetstream.Open(t.Context(), server.Config(broker.Publisher))
	check(t, err)
	defer producer.Conn.Close()
	move := event.Subject("shipments.moved.v1")
	send := func(id string, at time.Time, revision, metres int64) uint64 {
		o := event.Occurrence{Entity: "tenant-one/trip-12", Revision: revision, OccurredAt: at}
		msg, err := move.EncodeProto(id, o, wrapperspb.Int64(metres))
		check(t, err)
		ack, err := broker.Send(t.Context(), producer, "SHIPMENTS", msg)
		check(t, err)
		return ack.Sequence
	}
	id, at := uuid.NewV7().String(), time.Now()
	first := send(id, at, 2, 70)
	pgtest.AwaitSQLWhileRunning(t, mileage, counter, 15*time.Second, 25*time.Millisecond, `SELECT
 EXISTS (SELECT FROM app.trips WHERE metres=70)
 AND to_regclass('app.river_job') IS NULL AND (SELECT count(*)=1 FROM app.inbox)`)
	send(uuid.NewV7().String(), time.Now(), 1, 60)
	pgtest.AwaitSQLWhileRunning(t, mileage, counter, 15*time.Second, 25*time.Millisecond, "SELECT EXISTS (SELECT FROM app.trips WHERE metres=130)")
	deadline := time.After(10 * time.Second)
	for send(id, at, 2, 70) == first {
		select {
		case <-deadline:
			t.Fatal("broker never admitted duplicate publication")
		case <-time.After(100 * time.Millisecond):
		}
	}
	send(uuid.NewV7().String(), time.Now(), 3, 15)
	pgtest.AwaitSQLWhileRunning(t, journal, audit, 15*time.Second, 25*time.Millisecond, `SELECT
 to_regclass('app.river_job') IS NULL AND count(*)=3 AND sum(metres)=145 FROM app.moves`)
	pgtest.AwaitSQLWhileRunning(t, mileage, counter, 15*time.Second, 25*time.Millisecond, `SELECT
 EXISTS (SELECT FROM app.trips WHERE metres=145) AND (SELECT count(*)=3 FROM app.inbox)`)
	stopHostProc(t, audit, "journal")
	stopHostProc(t, counter, "mileage")
}
