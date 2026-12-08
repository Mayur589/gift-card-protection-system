package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"giftcardledger/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func fixtureDB(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	config, err := pgxpool.ParseConfig(os.Getenv("LEDGER_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 24
	admin, err := pgxpool.NewWithConfig(ctx, config.Copy())
	if err != nil {
		t.Fatal(err)
	}
	schemaName := fmt.Sprintf("ledger_load_%d", time.Now().UnixNano())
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
	return pool, ctx
}

type lostAckTransport struct {
	base http.RoundTripper
	drop atomic.Bool
	lost atomic.Int64
}

var errLost = errors.New("simulated lost response after commit")

func (transport *lostAckTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := transport.base.RoundTrip(request)
	if err == nil && response.StatusCode == 200 && request.Method == "POST" && transport.drop.CompareAndSwap(true, false) {
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		transport.lost.Add(1)
		return nil, errLost
	}
	return response, err
}

type testBatch struct {
	Store       string         `json:"store_id"`
	Terminal    string         `json:"terminal_id"`
	Incarnation string         `json:"incarnation"`
	Events      []ledger.Event `json:"events"`
}

func requestJSON(ctx context.Context, client *http.Client, url, token string, payload, result any) error {
	method := "GET"
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		method, body = "POST", bytes.NewReader(raw)
	}
	request, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return fmt.Errorf("%s: %s", request.URL.Path, response.Status)
	}
	return json.NewDecoder(response.Body).Decode(result)
}

func TestCheckoutFixture100K(t *testing.T) {
	if os.Getenv("LEDGER_TEST_DSN") == "" || os.Getenv("LEDGER_LOAD_FIXTURE") != "1" {
		t.Skip("set LEDGER_TEST_DSN and LEDGER_LOAD_FIXTURE=1 to run 100,000 HTTP events")
	}
	pool, ctx := fixtureDB(t)
	when := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	const storeCount = 10
	const perStore = 10_000
	const financeToken = "finance-fixture-01234567890123456789"
	const terminalToken = "checkout-fixture-01234567890123456789-"
	replicas := make([]*httptest.Server, 2)
	for i := range replicas {
		service := &ledger.Service{DB: pool, Now: func() time.Time { return when }}
		if i == 0 {
			if err := service.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for store := range storeCount {
				id := fmt.Sprintf("shop-%02d", store)
				if err := service.AddStore(ctx, id, "UTC", ""); err != nil {
					t.Fatal(err)
				}
				if err := service.Enroll(ctx, ledger.Terminal{ID: id, Store: id, Incarnation: "first"}, terminalToken+id, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		replicas[i] = httptest.NewServer(API{Ledger: service, FinanceToken: financeToken}.Handler())
		t.Cleanup(replicas[i].Close)
	}

	// An independently computed prefix sum checks that Finance only sees complete batches.
	prefix := make([][]int64, storeCount)
	reports := make([]string, storeCount)
	for i := range storeCount {
		prefix[i] = make([]int64, perStore+1)
		reports[i] = fmt.Sprintf("/v1/stores/shop-%02d/business-days/2026-12-08/totals", i)
		for j := 1; j <= perStore; j++ {
			prefix[i][j] = prefix[i][j-1] + int64((j*17+i*101)%997+1)
		}
	}
	transport := &lostAckTransport{base: http.DefaultTransport}
	transport.drop.Store(true)
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	read := func(i, replica int) (ledger.Report, error) {
		var report ledger.Report
		err := requestJSON(ctx, client, replicas[replica].URL+reports[i], financeToken, nil, &report)
		if err != nil {
			return report, err
		}
		position := report.Position
		if position < 0 || position > perStore || position%ledger.MaxBatch != 0 {
			return report, fmt.Errorf("shop %d has partial batch position %d", i, position)
		}
		if position != 0 && (len(report.Totals) != 1 || report.Totals[0].Sales != prefix[i][position] ||
			report.Totals[0].Currency != "USD" || report.Totals[0].Tender != 0 || report.Totals[0].Liability != 0) {
			return report, fmt.Errorf("shop %d has inconsistent totals %+v at %d", i, report.Totals, position)
		}
		return report, nil
	}

	started := time.Now()
	stopReading := make(chan struct{})
	readDone := make(chan int)
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		var reads sync.WaitGroup
		var count atomic.Int64
		for next := 0; ; next++ {
			select {
			case <-stopReading:
				reads.Wait()
				readDone <- int(count.Load())
				return
			case <-ticker.C:
				reads.Go(func() {
					if _, err := read(next%storeCount, next%len(replicas)); err != nil {
						t.Error(err)
						return
					}
					count.Add(1)
				})
			}
		}
	}()
	var writers sync.WaitGroup
	for i := range storeCount {
		writers.Go(func() {
			id := fmt.Sprintf("shop-%02d", i)
			for start := 1; start <= perStore; start += ledger.MaxBatch {
				replica := (i + (start-1)/ledger.MaxBatch) % len(replicas)
				batch := testBatch{Store: id, Terminal: id, Incarnation: "first"}
				for j := start; j < start+ledger.MaxBatch; j++ {
					batch.Events = append(batch.Events, ledger.Event{ID: fmt.Sprintf("%s-%05d", id, j),
						Type: "sale", Sequence: int64(j), OccurredAt: when, Currency: "USD", Amount: prefix[i][j] - prefix[i][j-1]})
				}
				var response struct {
					Outcomes []ledger.Outcome `json:"outcomes"`
				}
				err := requestJSON(ctx, client, replicas[replica].URL+"/v1/event-batches", terminalToken+id, batch, &response)
				expected := "posted"
				if errors.Is(err, errLost) {
					expected = "duplicate"
					err = requestJSON(ctx, client, replicas[1-replica].URL+"/v1/event-batches", terminalToken+id, batch, &response)
				}
				if err != nil || len(response.Outcomes) != ledger.MaxBatch {
					t.Errorf("shop %d batch %d: received %d outcomes: %v", i, start, len(response.Outcomes), err)
					return
				}
				for j, out := range response.Outcomes {
					if out.Status != expected || out.Position != int64(start+j) ||
						(expected == "duplicate" && out.OriginalStatus != "posted") {
						t.Errorf("shop %d: unexpected outcome %+v", i, out)
						return
					}
				}
			}
		})
	}
	writers.Wait()
	elapsed := time.Since(started)
	close(stopReading)
	readCount := <-readDone
	for i := range storeCount {
		report, err := read(i, i%len(replicas))
		if err != nil || len(report.Totals) != 1 || report.Position != perStore {
			t.Fatalf("shop %d final report=%+v err=%v", i, report, err)
		}
		got := sha256.Sum256([]byte(fmt.Sprintf("%s,%s,%s,%d,%d,%d\n", report.StoreID, report.Day,
			report.Totals[0].Currency, report.Totals[0].Sales, report.Totals[0].Tender, report.Totals[0].Liability)))
		want := sha256.Sum256([]byte(fmt.Sprintf("shop-%02d,2026-12-08,USD,%d,0,0\n", i, prefix[i][perStore])))
		if got != want {
			t.Fatalf("shop %d checksum = %x; want %x", i, got, want)
		}
		t.Logf("%s SHA-256=%x", report.StoreID, got)
	}
	rate := float64(readCount) / elapsed.Seconds()
	if transport.lost.Load() != 1 || rate < 48 {
		t.Fatalf("lost=%d completed read rate=%.2f/s, expected one loss and sustained 50 requests/s", transport.lost.Load(), rate)
	}
	t.Logf("100,000 events in %s; %d Finance reads (%.2f/s); lost acknowledgement retried through second replica",
		elapsed.Round(time.Millisecond), readCount, rate)
}
