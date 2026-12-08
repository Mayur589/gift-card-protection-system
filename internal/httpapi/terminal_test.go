package httpapi

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"giftcardledger/internal/ledger"
)

// The local test witness exercises the subprocess protocol with real signatures.
// Production wallets use a provisioned hardware counter.
const testWitness = `#!/usr/bin/env python3
import base64
import json
from pathlib import Path
import subprocess
import sys

here = Path(__file__).parent
counter_file = here / "witness-counter"
counter = int(counter_file.read_text()) if counter_file.exists() else 0
request = json.load(sys.stdin)
if sys.argv[1] == "read":
    public = subprocess.check_output(["openssl", "pkey", "-in", here / "key.pem", "-pubout", "-outform", "DER"])
    print(json.dumps({"counter": counter, "device_key": base64.b64encode(public).decode()}))
else:
    assert request["expected"] == counter
    signature = subprocess.run(
        ["openssl", "dgst", "-sha256", "-sign", here / "key.pem"],
        input=base64.b64decode(request["message"]), capture_output=True, check=True,
    ).stdout
    counter_file.write_text(str(counter + 1))
    print(json.dumps({"counter": counter + 1, "signature": base64.b64encode(signature).decode()}))
`

func TestCashierAndSync(t *testing.T) {
	if os.Getenv("LEDGER_TEST_DSN") == "" {
		t.Skip("set LEDGER_TEST_DSN to run the terminal integration test")
	}
	for _, name := range []string{"python3", "openssl"} {
		if _, err := exec.LookPath(name); err != nil {
			t.Skipf("%s is required for the terminal integration test", name)
		}
	}
	pool, ctx := fixtureDB(t)
	var now atomic.Int64
	wall := time.Now().UTC().Truncate(time.Second)
	now.Store(wall.Unix())
	s := &ledger.Service{DB: pool, Now: func() time.Time { return time.Unix(now.Load(), 0).UTC() }}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	const token = "terminal-fixture-01234567890123456789"
	const finance = "finance-fixture-01234567890123456789"
	term := ledger.Terminal{ID: "pos", Incarnation: "first", Store: "store"}
	if err := s.AddStore(ctx, term.Store, "UTC", wall.Format(ledger.Day)); err != nil {
		t.Fatal(err)
	}
	if err := s.Enroll(ctx, term, token, public); err != nil {
		t.Fatal(err)
	}
	if err := s.AddCard(ctx, "card", "USD", 3000, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Issue(ctx, term, "offline-grant", "card", 1200); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "key.pem"),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}), 0600); err != nil {
		t.Fatal(err)
	}
	witness := filepath.Join(dir, "witness")
	if err := os.WriteFile(witness, []byte(testWitness), 0700); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Ledger: s, FinanceToken: finance}.Handler())
	defer server.Close()
	db := filepath.Join(dir, "pos.sqlite")
	pos := func(path, url string, args ...string) (string, error) {
		parameters := []string{"-m", "terminal.pos", "--db", path, "--terminal", term.ID, "--incarnation", term.Incarnation,
			"--store", term.Store, "--witness", witness, "--url", url}
		cmd := exec.CommandContext(ctx, "python3", append(parameters, args...)...)
		cmd.Dir = "../.."
		cmd.Env = append(os.Environ(), "TERMINAL_TOKEN="+token)
		raw, err := cmd.CombinedOutput()
		return string(raw), err
	}
	check := func(url string, args ...string) []byte {
		t.Helper()
		raw, err := pos(db, url, args...)
		if err != nil {
			t.Fatalf("%v: %v: %s", args, err, raw)
		}
		return []byte(raw)
	}
	copyDB := func(destination string, tamper bool) {
		t.Helper()
		script := `import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as source, sqlite3.connect(sys.argv[2]) as target:
    source.backup(target)
    if sys.argv[3] == 'true':
        target.execute('UPDATE offline_allowances SET spent=0')
`
		cmd := exec.CommandContext(ctx, "python3", "-c", script, db, destination, strconv.FormatBool(tamper))
		if raw, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("copy journal: %v: %s", err, raw)
		}
	}

	check(server.URL, "sync")
	stale := filepath.Join(dir, "stale.sqlite")
	copyDB(stale, false)
	offline := "http://127.0.0.1:1"
	receipt := check(offline, "checkout", "1200", "USD", "--sale-id", "offline-sale", "--grant", "offline-grant", "--gift-amount", "1000")
	if string(check(offline, "receipt", "offline-sale")) != string(receipt) {
		t.Fatal("receipt did not survive process restart")
	}
	edited := filepath.Join(dir, "edited.sqlite")
	copyDB(edited, true)
	for _, copy := range []string{stale, edited} {
		raw, err := pos(copy, offline, "checkout", "100", "USD", "--grant", "offline-grant")
		if err == nil || !strings.Contains(raw, "offline journal") {
			t.Fatalf("restored or altered journal accepted gift-card spend: %s %v", raw, err)
		}
	}
	now.Store(wall.Add(6 * time.Hour).Unix())
	check(server.URL, "release", "offline-grant")
	data := check(server.URL, "sync")
	var status struct {
		Events       map[string]int `json:"events"`
		Acknowledged int            `json:"acknowledged_sequence"`
	}
	if err := json.Unmarshal(data, &status); err != nil || status.Acknowledged != 3 || status.Events["posted"] != 3 {
		t.Fatalf("sync = %s: %v", data, err)
	}
	var balance, outstanding int64
	if err := pool.QueryRow(ctx, "SELECT balance,outstanding FROM cards WHERE id='card'").
		Scan(&balance, &outstanding); err != nil || balance != 2000 || outstanding != 0 {
		t.Fatalf("settlement = %d %d %v", balance, outstanding, err)
	}
	raw, err := pos(db, offline, "checkout-online", "800", "USD", "--sale-id", "online-sale", "--card", "card")
	if err == nil || !strings.Contains(raw, "retry preserves") {
		t.Fatalf("online intent did not survive loss of connectivity: %s %v", raw, err)
	}
	check(server.URL, "checkout-online", "800", "USD", "--sale-id", "online-sale", "--card", "card")
	check(server.URL, "sync")
	var sales, tender, liability int64
	err = pool.QueryRow(ctx, "SELECT sum(sales),sum(tender),sum(liability) FROM daily_totals WHERE store_id='store'").
		Scan(&sales, &tender, &liability)
	if err != nil || sales != 2000 || tender != 1800 || liability != -1800 {
		t.Fatal(fmt.Errorf("totals = %d %d %d: %w", sales, tender, liability, err))
	}
}
