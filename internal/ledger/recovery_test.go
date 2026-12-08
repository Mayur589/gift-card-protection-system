package ledger

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testDB(t *testing.T) (*Service, context.Context) {
	t.Helper()
	dsn := os.Getenv("LEDGER_TEST_DSN")
	if dsn == "" {
		t.Skip("set LEDGER_TEST_DSN to run PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	t.Cleanup(cancel)
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.NewWithConfig(ctx, config.Copy())
	if err != nil {
		t.Fatal(err)
	}
	schemaName := fmt.Sprintf("ledger_test_%d", time.Now().UnixNano())
	schema := pgx.Identifier{schemaName}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer admin.Close()
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	config.ConnConfig.RuntimeParams["search_path"] = schemaName
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	service := &Service{DB: pool, Now: func() time.Time {
		return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	}}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return service, ctx
}

func TestProjectionRepair(t *testing.T) {
	s, ctx := testDB(t)
	term := Terminal{ID: "terminal", Incarnation: "first", Store: "store"}
	if err := s.AddStore(ctx, term.Store, "UTC", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Enroll(ctx, term, "long-test-token-1234567890123456", nil); err != nil {
		t.Fatal(err)
	}
	add := func(id string, seq, amount int64) {
		t.Helper()
		out, err := s.Ingest(ctx, term, []Event{{ID: id, Type: "sale", Sequence: seq,
			OccurredAt: s.Now(), Currency: "USD", Amount: amount}})
		if err != nil || len(out) != 1 || out[0].Status != "posted" {
			t.Fatalf("ingest = %v, %v", out, err)
		}
	}
	add("sale-first", 1, 450)
	path := filepath.Join(t.TempDir(), "snapshot.json")
	if err := s.SaveSnapshot(ctx, path); err != nil {
		t.Fatal(err)
	}
	add("sale-second", 2, 150)
	if result, err := s.VerifyReplay(ctx, path); err != nil {
		t.Fatalf("verify = %v, %v", result, err)
	}
	if _, err := s.DB.Exec(ctx, "DELETE FROM daily_totals"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.VerifyReplay(ctx, path); err == nil {
		t.Fatal("missing projection was not detected")
	}
	if _, err := s.RestoreProjection(ctx, path); err != nil {
		t.Fatal(err)
	}
	result, err := s.VerifyReplay(ctx, path)
	if err != nil || result.Live != result.Full || result.Live != result.Snapshot {
		t.Fatalf("repair = %v, %v", result, err)
	}
	if _, err := s.DB.Exec(ctx, "UPDATE postings SET sales=0"); err == nil {
		t.Fatal("posting log is mutable")
	}
}

func TestReplayTenMillion(t *testing.T) {
	if os.Getenv("LEDGER_REPLAY_BENCH") != "1" {
		t.Skip("set LEDGER_REPLAY_BENCH=1 to benchmark ten million events")
	}
	s, ctx := testDB(t)
	const stores = 10
	const perStore = 1_000_000
	const tail = 20_000
	token := "long-replay-token-1234567890123456-"
	for i := range stores {
		id := fmt.Sprintf("replay-%02d", i)
		if err := s.AddStore(ctx, id, "UTC", ""); err != nil {
			t.Fatal(err)
		}
		if err := s.Enroll(ctx, Terminal{id, "inc", id}, token+id, nil); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	const seed = `
		INSERT INTO events (id,store_id,terminal_id,incarnation,seq,kind,original_day,body)
		SELECT $1||':'||g,$1,$1,'inc',g,'sale',DATE '2026-12-08'-(g % 90),
			jsonb_build_object('id',$1||':'||g,'type','sale','sequence',g,'amount',g % 991 + 1,'currency','USD',
				'occurred_at', (DATE '2026-12-08'-(g % 90))::text || 'T10:00:00Z')
		FROM generate_series($2::integer,$3::integer) AS g;
		INSERT INTO postings
		SELECT $1,g,$1||':'||g,DATE '2026-12-08'-(g % 90),DATE '2026-12-08'-(g % 90),'USD',g % 991+1,0,0
		FROM generate_series($2::integer,$3::integer) AS g;
		INSERT INTO daily_totals
		SELECT $1,DATE '2026-12-08'-(g % 90),'USD',sum(g % 991+1),0,0 FROM generate_series($2::integer,$3::integer) AS g GROUP BY 2
		ON CONFLICT (store_id,day,currency) DO UPDATE SET sales=daily_totals.sales+excluded.sales;
		UPDATE stores SET position=$3 WHERE id=$1;
	`
	load := func(first, last int) {
		t.Helper()
		for i := range stores {
			id := fmt.Sprintf("replay-%02d", i)
			err := s.write(ctx, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, seed, pgx.QueryExecModeSimpleProtocol, id, first, last)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	prefix := perStore - tail/stores
	load(1, prefix)
	path := filepath.Join(t.TempDir(), "snapshot.json")
	if err := s.SaveSnapshot(ctx, path); err != nil {
		t.Fatal(err)
	}
	load(prefix+1, perStore)
	var count int64
	if err := s.DB.QueryRow(ctx, "SELECT sum(position) FROM stores").Scan(&count); err != nil || count != stores*perStore {
		t.Fatal(errors.Join(err, fmt.Errorf("positions total %d", count)))
	}
	t.Logf("Loaded %d events in %s (%d since snapshot)", count, time.Since(start).Round(time.Millisecond), tail)
	result, err := s.VerifyReplay(ctx, path)
	t.Logf("full=%s snapshot+tail=%s SHA-256=%s", result.FullTime, result.SnapshotTime, result.Live)
	if err != nil {
		t.Fatal(err)
	}
}
