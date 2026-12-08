package ledger

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	_ "embed"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	Day       = "2006-01-02"
	MaxAmount = 1_000_000_000_000
	MaxBatch  = 500
)

var (
	ErrUnauthorized = errors.New("unauthorized")
	ErrInvalid      = errors.New("invalid request")
	ErrConflict     = errors.New("conflict")
	ErrNotFound     = errors.New("not found")
	idPattern       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

//go:embed schema.sql
var schema string

type Service struct {
	DB              *pgxpool.Pool
	RequiredStandby string
	// Now is optional and allows deterministic cutoff tests.
	Now func() time.Time
}

type Terminal struct {
	ID, Incarnation, Store string
}

var digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type Event struct {
	ID         string    `json:"id"`
	Sequence   int64     `json:"sequence"`
	Type       string    `json:"type"`
	OccurredAt time.Time `json:"occurred_at"`
	SaleID     string    `json:"sale_id,omitempty"`
	Currency   string    `json:"currency,omitempty"`
	Amount     int64     `json:"amount,omitempty"`
	GrantID    string    `json:"grant_id,omitempty"`
	AccountID  string    `json:"account_id,omitempty"`
	Counter    int64     `json:"device_counter,omitempty"`
	StateHash  string    `json:"device_state_sha256,omitempty"`
	Signature  []byte    `json:"device_signature,omitempty"`
}

type Outcome struct {
	ID             string `json:"id"`
	Status         string `json:"status"`
	OriginalStatus string `json:"original_status,omitempty"`
	Reason         string `json:"reason,omitempty"`
	Position       int64  `json:"position,omitempty"`
}

type Authorization struct {
	ID       string `json:"redemption_id"`
	CardID   string `json:"card_id"`
	SaleID   string `json:"sale_id"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency,omitempty"`
}

type Decision struct {
	ID     string `json:"redemption_id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type Grant struct {
	ID       string `json:"id"`
	CardID   string `json:"card_id"`
	Currency string `json:"currency"`
	Amount   int64  `json:"amount"`
	Settled  int64  `json:"settled"`
}

type storeState struct {
	id, closed string
	zone       *time.Location
	now        time.Time
	position   int64
}

type Totals struct {
	Currency  string `json:"currency"`
	Sales     int64  `json:"net_sales"`
	Tender    int64  `json:"gift_card_tender"`
	Liability int64  `json:"gift_card_liability"`
}

func ValidID(value string) bool   { return idPattern.MatchString(value) }
func validMoney(value int64) bool { return value > 0 && value <= MaxAmount }
func validToken(token string) bool {
	return len(token) >= 32 && len(token) <= 256 && !strings.ContainsAny(token, " \t\r\n")
}
func tokenDigest(token string) [32]byte { return sha256.Sum256([]byte(token)) }

func (s *Service) Migrate(ctx context.Context) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(645282631)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema, pgx.QueryExecModeSimpleProtocol)
		return err
	})
}

func (s *Service) write(ctx context.Context, work func(pgx.Tx) error) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := work(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return s.confirmDurability(ctx, nil)
}

func (s *Service) clock(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	if s.Now != nil {
		return s.Now(), nil
	}
	var now time.Time
	err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now, err
}

func (s *Service) lockStore(ctx context.Context, tx pgx.Tx, id string) (storeState, error) {
	store := storeState{id: id}
	var zone string
	err := tx.QueryRow(ctx, `SELECT zone, closed_through::text, position FROM stores
		WHERE id=$1 FOR UPDATE`, id).Scan(&zone, &store.closed, &store.position)
	if errors.Is(err, pgx.ErrNoRows) {
		return store, ErrNotFound
	}
	if err != nil {
		return store, err
	}
	store.zone, err = time.LoadLocation(zone)
	if err != nil {
		return store, err
	}
	store.now, err = s.clock(ctx, tx)
	return store, err
}

func (s *Service) Authenticate(ctx context.Context, token string) (Terminal, error) {
	var terminal Terminal
	if !validToken(token) {
		return terminal, ErrUnauthorized
	}
	key := tokenDigest(token)
	err := s.DB.QueryRow(ctx, "SELECT id, incarnation, store_id FROM terminals WHERE token_hash=$1 AND NOT revoked", key[:]).
		Scan(&terminal.ID, &terminal.Incarnation, &terminal.Store)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrUnauthorized
	}
	return terminal, err
}

func terminalState(ctx context.Context, tx pgx.Tx, terminal Terminal) (bool, []byte, error) {
	var active bool
	var key []byte
	err := tx.QueryRow(ctx, `SELECT active, device_key FROM terminals
		WHERE id=$1 AND incarnation=$2 AND store_id=$3 AND NOT revoked`, terminal.ID, terminal.Incarnation, terminal.Store).
		Scan(&active, &key)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrUnauthorized
	}
	return active, key, err
}

func (e Event) validID() bool {
	return ValidID(e.ID) && !strings.HasPrefix(e.ID, "online:") && e.Sequence > 0
}

func (e Event) validated() string {
	if !e.validID() || e.OccurredAt.IsZero() || e.OccurredAt.Year() < 1900 || e.OccurredAt.Year() > 9998 {
		return "invalid_event_identity"
	}
	if e.Type != "gift_card_offline" && e.Type != "allowance_release" &&
		(e.GrantID != "" || e.Counter != 0 || e.StateHash != "" || len(e.Signature) != 0) {
		return "unexpected_device_action"
	}
	switch e.Type {
	case "sale":
		if validMoney(e.Amount) && currencyPattern.MatchString(e.Currency) && e.SaleID == "" && e.AccountID == "" {
			return ""
		}
	case "return":
		if validMoney(e.Amount) && e.Currency == "" && ValidID(e.SaleID) && e.AccountID == "" {
			return ""
		}
	case "void":
		if e.Amount == 0 && e.Currency == "" && ValidID(e.SaleID) && e.AccountID == "" {
			return ""
		}
	case "gift_card_offline":
		if validMoney(e.Amount) && ValidID(e.GrantID) && ValidID(e.SaleID) && e.Currency == "" &&
			e.AccountID == "" && e.Counter > 0 && digestPattern.MatchString(e.StateHash) && len(e.Signature) >= 8 && len(e.Signature) <= 72 {
			return ""
		}
	case "allowance_release":
		if e.Amount >= 0 && e.Amount <= MaxAmount && ValidID(e.GrantID) && e.SaleID == "" &&
			e.Currency == "" && e.AccountID == "" && e.Counter > 0 && digestPattern.MatchString(e.StateHash) && len(e.Signature) >= 8 && len(e.Signature) <= 72 {
			return ""
		}
	case "loyalty_earn", "loyalty_burn":
		if validMoney(e.Amount) && ValidID(e.AccountID) && e.SaleID == "" && e.Currency == "" {
			return ""
		}
	}
	return "invalid_event_fields"
}

// DeviceMessage is also encoded by the terminal witness client. IDs cannot contain newlines.
func (e Event) DeviceMessage(terminal Terminal) []byte {
	return fmt.Appendf(nil, "ledger-device-v1\n%s\n%s\n%s\n%d\n%s\n%d\n%d\n%s\n%s\n%s\n%d\n%s",
		terminal.ID, terminal.Incarnation, terminal.Store, e.Counter, e.ID, e.Sequence,
		e.OccurredAt.UnixMicro(), e.Type, e.GrantID, e.SaleID, e.Amount, e.StateHash)
}

func parseDeviceKey(raw []byte) *ecdsa.PublicKey {
	key, err := x509.ParsePKIXPublicKey(raw)
	if err != nil {
		return nil
	}
	publicKey, ok := key.(*ecdsa.PublicKey)
	if !ok || publicKey.Curve != elliptic.P256() {
		return nil
	}
	return publicKey
}

func (e Event) verifyDevice(terminal Terminal, raw []byte) bool {
	key := parseDeviceKey(raw)
	digest := sha256.Sum256(e.DeviceMessage(terminal))
	return key != nil && ecdsa.VerifyASN1(key, digest[:], e.Signature)
}

func (s *Service) confirmDurability(ctx context.Context, tx pgx.Tx) error {
	if s.RequiredStandby == "" {
		return nil
	}
	// A canceled synchronous commit can leave WAL committed locally. A
	// successful retry must also wait for a standby, even if it made no changes.
	query := s.DB.QueryRow
	if tx != nil {
		query = tx.QueryRow
	}
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var lsn string
	if err := query(wait, "SELECT pg_current_wal_flush_lsn()::text").Scan(&lsn); err != nil {
		return err
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var durable bool
		err := query(wait, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_replication WHERE application_name=$1 AND sync_state IN ('sync','quorum')
			AND flush_lsn >= $2::pg_lsn)`, s.RequiredStandby, lsn).Scan(&durable)
		if err != nil {
			return err
		}
		if durable {
			return nil
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("wait for standby durability: %w", wait.Err())
		case <-ticker.C:
		}
	}
}
