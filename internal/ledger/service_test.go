package ledger

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func enrollTest(t *testing.T, s *Service, ctx context.Context, id string, device []byte) Terminal {
	t.Helper()
	term := Terminal{ID: id, Incarnation: "first", Store: id}
	if err := s.AddStore(ctx, term.Store, "UTC", "2026-12-07"); err != nil {
		t.Fatal(err)
	}
	if err := s.Enroll(ctx, term, "long-test-token-1234567890123456-"+id, device); err != nil {
		t.Fatal(err)
	}
	return term
}

func TestCloseRaceAndOrphans(t *testing.T) {
	s, ctx := testDB(t)
	var now atomic.Int64
	before, _ := time.Parse(time.RFC3339, "2026-12-08T01:59:59Z")
	now.Store(before.Unix())
	s.Now = func() time.Time { return time.Unix(now.Load(), 0).UTC() }
	term := enrollTest(t, s, ctx, "store", nil)
	monday := before.Add(-3 * time.Hour)
	event := func(id, kind, ref string, seq, value int64, occurred time.Time) Event {
		e := Event{ID: id, Type: kind, SaleID: ref, Sequence: seq, Amount: value, OccurredAt: occurred}
		if kind == "sale" {
			e.Currency = "USD"
		}
		return e
	}
	post := func(e Event, status string) {
		t.Helper()
		out, err := s.Ingest(ctx, term, []Event{e})
		if err != nil || len(out) != 1 || out[0].Status != status {
			t.Fatalf("ingest = %v, %v", out, err)
		}
	}
	firstSale := event("first", "sale", "", 1, 700, monday)
	void := event("void", "void", "voided-sale", 3, 0, monday)
	post(firstSale, "posted")
	post(void, "pending")
	post(event("voided-sale", "sale", "", 2, 500, monday), "posted")
	post(void, "duplicate")
	now.Store(before.Add(time.Second).Unix())
	late := event("late-sale", "sale", "", 4, 450, monday)
	errs := make(chan error, 2)
	go func() { errs <- s.CloseStore(ctx, term.Store) }()
	go func() {
		_, err := s.Ingest(ctx, term, []Event{late})
		errs <- err
	}()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	report, err := s.Report(ctx, term.Store, "2026-12-07")
	if err != nil || report.Status != "closed" || len(report.Totals) != 1 || report.Totals[0].Sales != 700 || report.Position != 3 {
		t.Fatalf("report = %+v, %v", report, err)
	}
	tuesday, err := s.Report(ctx, term.Store, "2026-12-08")
	if err != nil || len(tuesday.Totals) != 1 || tuesday.Totals[0].Sales != 450 {
		t.Fatalf("tuesday = %+v, %v", tuesday, err)
	}
	adjustments, err := s.Adjustments(ctx, term.Store, tuesday.Day, 0, tuesday.Position)
	if err != nil || len(adjustments) != 1 || adjustments[0].OriginalDay != report.Day ||
		adjustments[0].EventID != late.ID || adjustments[0].Sales != 450 {
		t.Fatalf("adjustments = %+v, %v", adjustments, err)
	}
	lost := errors.New("Finance lost the acknowledgement")
	attempts := 0
	deliver := func(_ context.Context, delivered Report) error {
		attempts++
		if delivered.StoreID != report.StoreID || delivered.Day != report.Day || delivered.Position != report.Position {
			t.Fatalf("unexpected report delivery: %+v", delivered)
		}
		if attempts == 1 {
			return lost
		}
		return nil
	}
	if delivered, err := s.DeliverOne(ctx, deliver); delivered || !errors.Is(err, lost) {
		t.Fatalf("first delivery = %v %v", delivered, err)
	}
	now.Add(1)
	if delivered, err := s.DeliverOne(ctx, deliver); !delivered || err != nil {
		t.Fatalf("retry delivery = %v %v", delivered, err)
	}
	if sent, err := s.DeliverOne(ctx, deliver); sent || err != nil || attempts != 2 {
		t.Fatalf("unexpected repeated delivery = %v %v %d", sent, err, attempts)
	}
}

func TestOnlineAuthorizationRaceAndLoyalty(t *testing.T) {
	s, ctx := testDB(t)
	terminals := []Terminal{enrollTest(t, s, ctx, "one", nil), enrollTest(t, s, ctx, "two", nil)}
	if err := s.AddCard(ctx, "card", "USD", 3000, 2000); err != nil {
		t.Fatal(err)
	}
	if err := s.AddLoyalty(ctx, "loyalty", 500); err != nil {
		t.Fatal(err)
	}
	decisions := make(chan Decision, 2)
	failures := make(chan error, 2)
	for i, terminal := range terminals {
		go func() {
			request := Authorization{ID: fmt.Sprintf("redemption-%d", i), CardID: "card", SaleID: fmt.Sprintf("sale-%d", i), Amount: 2000}
			decision, err := s.Authorize(ctx, terminal, request)
			if err == nil {
				retry, retryErr := s.Authorize(ctx, terminal, request)
				if retryErr != nil || retry != decision {
					err = fmt.Errorf("different authorization on retry = %+v, %v", retry, retryErr)
				}
			}
			decisions <- decision
			failures <- err
		}()
	}
	approved := 0
	for range terminals {
		if err := <-failures; err != nil {
			t.Fatal(err)
		}
		if (<-decisions).Status == "approved" {
			approved++
		}
	}
	if approved != 1 {
		t.Fatalf("expected one approved, got %d", approved)
	}
	var settled int64
	if err := s.DB.QueryRow(ctx, "SELECT balance FROM cards WHERE id='card'").Scan(&settled); err != nil || settled != 1000 {
		t.Fatalf("card balance = %d, %v", settled, err)
	}
	var wait sync.WaitGroup
	for i, terminal := range terminals {
		wait.Go(func() {
			ev := Event{ID: fmt.Sprintf("burn-%d", i), Sequence: 1, Type: "loyalty_burn",
				AccountID: "loyalty", Amount: 300, OccurredAt: s.Now()}
			for range 2 {
				if _, err := s.Ingest(ctx, terminal, []Event{ev}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wait.Wait()
	var balance, deficit int64
	if err := s.DB.QueryRow(ctx, `SELECT balance,(SELECT max(deficit) FROM deficits WHERE kind='loyalty')
		FROM loyalty WHERE id='loyalty'`).Scan(&balance, &deficit); err != nil || balance != -100 || deficit != 100 {
		t.Fatalf("loyalty = %d, %d, %v", balance, deficit, err)
	}
	_, err := s.Ingest(ctx, terminals[0], []Event{{ID: "earn", Sequence: 2, Type: "loyalty_earn",
		AccountID: "loyalty", Amount: 125, OccurredAt: s.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRow(ctx, "SELECT balance FROM loyalty WHERE id='loyalty'").Scan(&balance); err != nil || balance != 25 {
		t.Fatalf("loyalty after earn = %d, %v", balance, err)
	}
}

type device struct {
	terminal Terminal
	key      *ecdsa.PrivateKey
	sequence int64
}

func makeDevice(t *testing.T, s *Service, ctx context.Context, id string) *device {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return &device{terminal: enrollTest(t, s, ctx, id, public), key: key}
}

func (d *device) action(t *testing.T, now time.Time, kind, grant string, amount int64) Event {
	t.Helper()
	d.sequence++
	e := Event{ID: fmt.Sprintf("%s-%d", d.terminal.ID, d.sequence), Sequence: d.sequence,
		Counter: d.sequence, StateHash: strings.Repeat("a", 64), Type: kind, Amount: amount, GrantID: grant, OccurredAt: now}
	if kind == "gift_card_offline" {
		e.SaleID = "checkout-" + e.ID
	}
	hash := sha256.Sum256(e.DeviceMessage(d.terminal))
	var err error
	e.Signature, err = ecdsa.SignASN1(rand.Reader, d.key, hash[:])
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestOfflineExposureAndRelease(t *testing.T) {
	s, ctx := testDB(t)
	devices := make([]*device, 5)
	batches := make([][]Event, len(devices))
	for i := range devices {
		devices[i] = makeDevice(t, s, ctx, fmt.Sprintf("offline-%d", i))
	}
	for i := range 40 {
		card := fmt.Sprintf("card-%02d", i)
		if err := s.AddCard(ctx, card, "USD", 3000, 2000); err != nil {
			t.Fatal(err)
		}
		count := 2 + i%4
		for store := range count {
			d := devices[store]
			amount := int64(5000 / count)
			if store == count-1 {
				amount += int64(5000 % count)
			}
			grant := fmt.Sprintf("%s-%d", card, store)
			if err := s.Issue(ctx, d.terminal, grant, card, amount); err != nil {
				t.Fatal(err)
			}
			batches[store] = append(batches[store], d.action(t, s.Now(), "gift_card_offline", grant, amount))
		}
		if err := s.Issue(ctx, devices[0].terminal, card+"-excess", card, 1); !errors.Is(err, ErrConflict) {
			t.Fatalf("oversized issue = %v", err)
		}
	}
	var wait sync.WaitGroup
	for i, d := range devices {
		wait.Go(func() {
			results, err := s.Ingest(ctx, d.terminal, batches[i])
			if err != nil {
				t.Error(err)
			}
			for _, out := range results {
				if out.Status != "posted" {
					t.Errorf("offline result = %+v", out)
				}
			}
		})
	}
	wait.Wait()
	var settled, flagged int
	err := s.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM cards WHERE balance=-2000 AND outstanding=0),
		(SELECT count(DISTINCT account_id) FROM deficits WHERE kind='gift_card' AND deficit=2000)`).
		Scan(&settled, &flagged)
	if err != nil || settled != 40 || flagged != 40 {
		t.Fatalf("settled=%d flagged=%d err=%v", settled, flagged, err)
	}

	d := devices[0]
	if err := s.AddCard(ctx, "release-card", "USD", 3000, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Issue(ctx, d.terminal, "release-grant", "release-card", 2700); err != nil {
		t.Fatal(err)
	}
	spend := d.action(t, s.Now(), "gift_card_offline", "release-grant", 2000)
	release := d.action(t, s.Now(), "allowance_release", "release-grant", 2000)
	next := Terminal{d.terminal.ID, "replacement", d.terminal.Store}
	replacementKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	replacementPublic, err := x509.MarshalPKIXPublicKey(&replacementKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Enroll(ctx, next, "replacement-token-01234567890123456789", replacementPublic); err != nil {
		t.Fatal(err)
	}
	if err := s.Issue(ctx, next, "new-grant", "release-card", 100); !errors.Is(err, ErrConflict) {
		t.Fatalf("replacement granted before reconciliation: %v", err)
	}
	out, err := s.Ingest(ctx, d.terminal, []Event{release})
	if err != nil || out[0].Status != "pending" {
		t.Fatalf("release before spends = %v, %v", out, err)
	}
	out, err = s.Ingest(ctx, d.terminal, []Event{spend, release})
	if err != nil || out[0].Status != "posted" || out[1].OriginalStatus != "posted" {
		t.Fatalf("release after spends = %v, %v", out, err)
	}
	if err := s.Issue(ctx, next, "new-grant", "release-card", 1000); err != nil {
		t.Fatal(err)
	}
}
