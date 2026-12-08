package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
)

func (s *Service) Ingest(ctx context.Context, terminal Terminal, events []Event) ([]Outcome, error) {
	if len(events) == 0 || len(events) > MaxBatch {
		return nil, ErrInvalid
	}
	out := make([]Outcome, 0, len(events))
	err := s.write(ctx, func(tx pgx.Tx) error {
		st, err := s.lockStore(ctx, tx, terminal.Store)
		if err != nil {
			return err
		}
		_, key, err := terminalState(ctx, tx, terminal)
		if err != nil {
			return err
		}
		if err := closeDue(ctx, tx, &st); err != nil {
			return err
		}
		if err := lockBatchAccounts(ctx, tx, terminal, events); err != nil {
			return err
		}
		for _, event := range events {
			event.OccurredAt = event.OccurredAt.UTC()
			result, err := ingestEvent(ctx, tx, &st, terminal, key, event)
			if err != nil {
				return fmt.Errorf("event %s: %w", event.ID, err)
			}
			out = append(out, result)
		}
		return savePosition(ctx, tx, st)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func lockBatchAccounts(ctx context.Context, tx pgx.Tx, terminal Terminal, events []Event) error {
	var grants, accounts []string
	for _, event := range events {
		if event.validated() != "" {
			continue
		}
		switch event.Type {
		case "gift_card_offline", "allowance_release":
			grants = append(grants, event.GrantID)
		case "loyalty_earn", "loyalty_burn":
			accounts = append(accounts, event.AccountID)
		}
	}
	// Every writer takes the store lock, then card locks, then loyalty locks.
	if len(grants) > 0 {
		_, err := tx.Exec(ctx, `SELECT id FROM cards WHERE id IN
			(SELECT card_id FROM grants WHERE id=ANY($1) AND terminal_id=$2 AND incarnation=$3)
			ORDER BY id FOR UPDATE`, grants, terminal.ID, terminal.Incarnation)
		if err != nil {
			return err
		}
	}
	if len(accounts) > 0 {
		_, err := tx.Exec(ctx, "SELECT id FROM loyalty WHERE id=ANY($1) ORDER BY id FOR UPDATE", accounts)
		return err
	}
	return nil
}

func ingestEvent(ctx context.Context, tx pgx.Tx, st *storeState, terminal Terminal,
	key []byte, event Event) (Outcome, error) {
	result := Outcome{ID: event.ID, Status: "rejected"}
	if !event.validID() {
		result.Reason = "invalid_event_identity"
		return result, nil
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return result, err
	}
	reason := event.validated()
	original := event.OccurredAt.In(st.zone).Format(Day)
	if event.OccurredAt.IsZero() {
		original = st.now.In(st.zone).Format(Day)
	}
	tag, err := tx.Exec(ctx, `INSERT INTO events (id, store_id, terminal_id, incarnation, seq, kind, sale_id, original_day, body)
		VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''),$8::date,$9) ON CONFLICT DO NOTHING`,
		event.ID, st.id, terminal.ID, terminal.Incarnation, event.Sequence, event.Type, event.SaleID, original, raw)
	if err != nil {
		return result, err
	}
	if tag.RowsAffected() == 0 {
		var matches bool
		err := tx.QueryRow(ctx, `SELECT e.body=$1::jsonb, o.status, o.reason, COALESCE(p.position,0)
			FROM events e JOIN event_outcomes o ON o.event_id=e.id LEFT JOIN postings p ON p.event_id=e.id
			WHERE e.id=$2 AND e.terminal_id=$3 AND e.incarnation=$4 AND e.seq=$5`,
			raw, event.ID, terminal.ID, terminal.Incarnation, event.Sequence).
			Scan(&matches, &result.OriginalStatus, &result.Reason, &result.Position)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && !matches {
			return Outcome{ID: event.ID, Status: "rejected", Reason: "event_identity_conflict"}, nil
		}
		result.Status = "duplicate"
		return result, err
	}

	switch {
	case reason != "":
		result.Reason = reason
	case event.OccurredAt.After(st.now.Add(5*time.Minute)) ||
		original > st.now.In(st.zone).Format(Day):
		result.Reason = "future_occurrence"
	default:
		if event.Type == "gift_card_offline" || event.Type == "allowance_release" {
			if !event.verifyDevice(terminal, key) {
				result.Reason = "invalid_device_signature"
				break
			}
			tag, err := tx.Exec(ctx, `INSERT INTO device_actions VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
				terminal.ID, terminal.Incarnation, event.Counter, event.ID)
			if err != nil {
				return result, err
			}
			if tag.RowsAffected() == 0 {
				result.Reason = "device_counter_reused"
				break
			}
		}
		result, err = applyEvent(ctx, tx, st, terminal, event, original)
		if err != nil {
			return result, err
		}
	}
	_, err = tx.Exec(ctx, "INSERT INTO event_outcomes VALUES ($1,$2,$3)", event.ID, result.Status, result.Reason)
	return result, err
}

func applyEvent(ctx context.Context, tx pgx.Tx, st *storeState, terminal Terminal, event Event, original string) (Outcome, error) {
	out := Outcome{ID: event.ID, Status: "posted"}
	switch event.Type {
	case "sale":
		if _, err := tx.Exec(ctx, "INSERT INTO sales VALUES ($1,$2,$3,$4)", st.id, event.ID, event.Currency, event.Amount); err != nil {
			return out, err
		}
		var err error
		out.Position, err = post(ctx, tx, st, event.ID, original, Totals{Currency: event.Currency, Sales: event.Amount})
		if err != nil {
			return out, err
		}
		return out, applyPendingReturns(ctx, tx, st, event.ID)
	case "void", "return":
		return reverseSale(ctx, tx, st, event, original)
	case "gift_card_offline", "allowance_release":
		return applyGrantEvent(ctx, tx, st, terminal, event, original)
	case "loyalty_earn", "loyalty_burn":
		return applyLoyalty(ctx, tx, event)
	default:
		return out, fmt.Errorf("unexpected event type %q", event.Type)
	}
}

func reverseSale(ctx context.Context, tx pgx.Tx, st *storeState, ev Event, original string) (Outcome, error) {
	out := Outcome{ID: ev.ID, Status: "posted"}
	var remaining int64
	var currency string
	err := tx.QueryRow(ctx, "SELECT remaining, currency FROM sales WHERE store_id=$1 AND id=$2", st.id, ev.SaleID).
		Scan(&remaining, &currency)
	if errors.Is(err, pgx.ErrNoRows) {
		var exists bool
		err = tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM events WHERE id=$1)", ev.SaleID).Scan(&exists)
		if exists {
			out.Status, out.Reason = "rejected", "invalid_sale_reference"
		} else {
			out.Status, out.Reason = "pending", "missing_sale"
		}
		return out, err
	}
	if err != nil {
		return out, err
	}
	amount := ev.Amount
	if ev.Type == "void" {
		amount = remaining
	}
	if amount > remaining {
		out.Status, out.Reason = "rejected", "return_exceeds_sale"
		return out, nil
	}
	if _, err = tx.Exec(ctx, "UPDATE sales SET remaining=remaining-$3 WHERE store_id=$1 AND id=$2", st.id, ev.SaleID, amount); err != nil {
		return out, err
	}
	out.Position, err = post(ctx, tx, st, ev.ID, original, Totals{Currency: currency, Sales: -amount})
	return out, err
}

func applyPendingReturns(ctx context.Context, tx pgx.Tx, st *storeState, saleID string) error {
	rows, err := tx.Query(ctx, `SELECT e.body, e.original_day::text FROM events e JOIN event_outcomes o ON e.id=o.event_id
		WHERE e.store_id=$1 AND e.sale_id=$2 AND e.kind IN ('return','void') AND o.status='pending'
		ORDER BY e.body->>'occurred_at', e.terminal_id, e.incarnation, e.seq, e.id`, st.id, saleID)
	if err != nil {
		return err
	}
	type pending struct {
		event Event
		day   string
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (pending, error) {
		var item pending
		var raw []byte
		if err := row.Scan(&raw, &item.day); err != nil {
			return item, err
		}
		return item, json.Unmarshal(raw, &item.event)
	})
	if err != nil {
		return err
	}
	for _, item := range items {
		out, err := reverseSale(ctx, tx, st, item.event, item.day)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE event_outcomes SET status=$2,reason=$3 WHERE event_id=$1", out.ID, out.Status, out.Reason); err != nil {
			return err
		}
	}
	return nil
}

func post(ctx context.Context, tx pgx.Tx, st *storeState, id, original string, delta Totals) (int64, error) {
	if st.position == math.MaxInt64 {
		return 0, errors.New("store ledger position exhausted")
	}
	day := original
	if day <= st.closed {
		day = st.now.In(st.zone).Format(Day)
	}
	if day <= st.closed {
		return 0, errors.New("store clock precedes last close")
	}
	st.position++
	_, err := tx.Exec(ctx, `WITH posted AS (
		INSERT INTO postings VALUES ($1,$2,$3,$4::date,$5::date,$6,$7,$8,$9)
		RETURNING store_id, posting_day, currency, sales, tender, liability
	) INSERT INTO daily_totals SELECT * FROM posted ON CONFLICT (store_id,day,currency)
	DO UPDATE SET sales=daily_totals.sales+excluded.sales, tender=daily_totals.tender+excluded.tender,
		liability=daily_totals.liability+excluded.liability`,
		st.id, st.position, id, original, day, delta.Currency, delta.Sales, delta.Tender, delta.Liability)
	return st.position, err
}

func savePosition(ctx context.Context, tx pgx.Tx, st storeState) error {
	_, err := tx.Exec(ctx, "UPDATE stores SET position=$2 WHERE id=$1 AND position<>$2", st.id, st.position)
	return err
}

func applyLoyalty(ctx context.Context, tx pgx.Tx, ev Event) (Outcome, error) {
	out := Outcome{ID: ev.ID, Status: "posted"}
	delta := ev.Amount
	if ev.Type == "loyalty_burn" {
		delta = -delta
	}
	var balance int64
	err := tx.QueryRow(ctx, `UPDATE loyalty SET balance=balance+$2 WHERE id=$1
		AND balance::numeric+$2 BETWEEN -9223372036854775807 AND 9223372036854775807 RETURNING balance`,
		ev.AccountID, delta).Scan(&balance)
	if errors.Is(err, pgx.ErrNoRows) {
		out.Status, out.Reason = "rejected", "unknown_account_or_balance_limit"
		return out, nil
	}
	if err == nil && balance < 0 {
		_, err = tx.Exec(ctx, "INSERT INTO deficits VALUES ($1,'loyalty',$2,$3)", ev.ID, ev.AccountID, -balance)
	}
	return out, err
}
