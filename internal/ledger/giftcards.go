package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func (s *Service) Authorize(ctx context.Context, terminal Terminal, request Authorization) (Decision, error) {
	decision := Decision{ID: request.ID, Status: "declined"}
	if !ValidID(request.ID) || !ValidID(request.CardID) || !ValidID(request.SaleID) || !validMoney(request.Amount) ||
		(request.Currency != "" && !currencyPattern.MatchString(request.Currency)) {
		return decision, ErrInvalid
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return decision, err
	}
	err = s.write(ctx, func(tx pgx.Tx) error {
		st, err := s.lockStore(ctx, tx, terminal.Store)
		if err != nil {
			return err
		}
		active, _, err := terminalState(ctx, tx, terminal)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO authorizations (id, terminal_id, incarnation, request, status)
			VALUES ($1,$2,$3,$4,'declined') ON CONFLICT DO NOTHING`,
			request.ID, terminal.ID, terminal.Incarnation, raw)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var matches bool
			err := tx.QueryRow(ctx, `SELECT request=$4::jsonb,status,reason FROM authorizations
				WHERE id=$1 AND terminal_id=$2 AND incarnation=$3`, request.ID, terminal.ID, terminal.Incarnation, raw).
				Scan(&matches, &decision.Status, &decision.Reason)
			if errors.Is(err, pgx.ErrNoRows) || err == nil && !matches {
				return ErrConflict
			}
			return err
		}
		if !active {
			return ErrUnauthorized
		}
		if err := closeDue(ctx, tx, &st); err != nil {
			return err
		}
		var available int64
		var currency string
		err = tx.QueryRow(ctx, "SELECT balance-outstanding,currency FROM cards WHERE id=$1 FOR UPDATE", request.CardID).
			Scan(&available, &currency)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			decision.Reason = "unknown_card"
		case err != nil:
			return err
		case request.Currency != "" && request.Currency != currency:
			decision.Reason = "currency_mismatch"
		case available < request.Amount:
			decision.Reason = "insufficient_available_balance"
		default:
			decision.Status = "approved"
			if _, err := tx.Exec(ctx, "UPDATE cards SET balance=balance-$2 WHERE id=$1", request.CardID, request.Amount); err != nil {
				return err
			}
		}
		day := st.now.In(st.zone).Format(Day)
		id := "online:" + request.ID
		body, err := json.Marshal(struct {
			Authorization
			Decision Decision `json:"decision"`
		}{request, decision})
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO events (id,store_id,terminal_id,incarnation,kind,sale_id,original_day,body)
			VALUES ($1,$2,$3,$4,'gift_card_online',$5,$6::date,$7)`, id, st.id, terminal.ID,
			terminal.Incarnation, request.SaleID, day, body); err != nil {
			return err
		}
		if decision.Status == "approved" {
			_, err = post(ctx, tx, &st, id, day,
				Totals{Currency: currency, Tender: request.Amount, Liability: -request.Amount})
			if err != nil {
				return err
			}
			if err := savePosition(ctx, tx, st); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, "UPDATE authorizations SET status=$2,reason=$3 WHERE id=$1",
			request.ID, decision.Status, decision.Reason)
		return err
	})
	return decision, err
}

func (s *Service) Allowances(ctx context.Context, terminal Terminal) ([]Grant, []byte, error) {
	var key []byte
	err := s.DB.QueryRow(ctx, `SELECT device_key FROM terminals WHERE id=$1 AND incarnation=$2
		AND NOT revoked`, terminal.ID, terminal.Incarnation).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrUnauthorized
	}
	if err != nil {
		return nil, nil, err
	}
	rows, err := s.DB.Query(ctx, `SELECT g.id,g.card_id,c.currency,g.granted,g.settled
		FROM grants g JOIN cards c ON c.id=g.card_id WHERE terminal_id=$1 AND incarnation=$2
		AND NOT released AND settled < granted ORDER BY g.id`, terminal.ID, terminal.Incarnation)
	if err != nil {
		return nil, nil, err
	}
	grants, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Grant, error) {
		var g Grant
		err := row.Scan(&g.ID, &g.CardID, &g.Currency, &g.Amount, &g.Settled)
		return g, err
	})
	return grants, key, err
}

func (s *Service) Issue(ctx context.Context, terminal Terminal, grantID, cardID string, amount int64) error {
	if !ValidID(grantID) || !ValidID(cardID) || !validMoney(amount) {
		return ErrInvalid
	}
	return s.write(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockStore(ctx, tx, terminal.Store); err != nil {
			return err
		}
		active, key, err := terminalState(ctx, tx, terminal)
		if err != nil {
			return err
		}
		if !active || len(key) == 0 {
			return ErrConflict
		}
		var unreconciled bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM grants WHERE terminal_id=$1 AND incarnation<>$2
			AND NOT released AND settled<granted)`, terminal.ID, terminal.Incarnation).Scan(&unreconciled)
		if err != nil {
			return err
		}
		if unreconciled {
			return fmt.Errorf("%w: earlier terminal grants still require reconciliation", ErrConflict)
		}

		// Reserve the idempotency key only after taking the card lock.
		var exists bool
		err = tx.QueryRow(ctx, "SELECT true FROM cards WHERE id=$1 FOR UPDATE", cardID).Scan(&exists)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO grants (id,card_id,terminal_id,incarnation,granted)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, grantID, cardID, terminal.ID, terminal.Incarnation, amount)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var matches bool
			err := tx.QueryRow(ctx, `SELECT card_id=$2 AND terminal_id=$3 AND incarnation=$4 AND granted=$5
				FROM grants WHERE id=$1`, grantID, cardID, terminal.ID, terminal.Incarnation, amount).Scan(&matches)
			if err == nil && !matches {
				return ErrConflict
			}
			return err
		}
		tag, err = tx.Exec(ctx, `UPDATE cards SET outstanding=outstanding+$2 WHERE id=$1
			AND balance::numeric-outstanding-$2 >= -exposure_limit::numeric
			AND outstanding::numeric+$2 <= 9223372036854775807`, cardID, amount)
		if err == nil && tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: exposure limit", ErrConflict)
		}
		return err
	})
}

func applyGrantEvent(ctx context.Context, tx pgx.Tx, st *storeState, terminal Terminal,
	ev Event, original string) (Outcome, error) {
	out := Outcome{ID: ev.ID, Status: "rejected"}
	var card, currency string
	var granted, settled int64
	var released bool
	var releaseID *string
	err := tx.QueryRow(ctx, `SELECT g.card_id,c.currency,g.granted,g.settled,g.released,g.release_event
		FROM grants g JOIN cards c ON c.id=g.card_id WHERE g.id=$1 AND g.terminal_id=$2 AND g.incarnation=$3`,
		ev.GrantID, terminal.ID, terminal.Incarnation).Scan(&card, &currency, &granted, &settled, &released, &releaseID)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && released {
		out.Reason = "grant_unavailable"
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if ev.Type == "allowance_release" {
		if releaseID != nil || ev.Amount > granted || ev.Amount < settled {
			out.Reason = "invalid_release_total"
			return out, nil
		}
		if _, err := tx.Exec(ctx, "UPDATE grants SET release_event=$2 WHERE id=$1", ev.GrantID, ev.ID); err != nil {
			return out, err
		}
		out.Status = "pending"
		out.Reason = "awaiting_prior_spends"
		if ev.Amount == settled {
			out.Status, out.Reason = "posted", ""
			err = releaseGrant(ctx, tx, ev.GrantID, card, granted-settled)
		}
		return out, err
	}
	ceiling := granted
	if releaseID != nil {
		if err := tx.QueryRow(ctx, "SELECT COALESCE((body->>'amount')::bigint,0) FROM events WHERE id=$1", *releaseID).
			Scan(&ceiling); err != nil {
			return out, err
		}
	}
	if ev.Amount > ceiling-settled {
		out.Reason = "allowance_exhausted"
		return out, nil
	}
	if _, err := tx.Exec(ctx, "UPDATE grants SET settled=settled+$2 WHERE id=$1", ev.GrantID, ev.Amount); err != nil {
		return out, err
	}
	var balance int64
	err = tx.QueryRow(ctx, `UPDATE cards SET balance=balance-$2,outstanding=outstanding-$2
		WHERE id=$1 RETURNING balance`, card, ev.Amount).Scan(&balance)
	if err != nil {
		return out, err
	}
	if balance < 0 {
		if _, err := tx.Exec(ctx, "INSERT INTO deficits VALUES ($1,'gift_card',$2,$3)", ev.ID, card, -balance); err != nil {
			return out, err
		}
	}
	if releaseID != nil && settled+ev.Amount == ceiling {
		if err := releaseGrant(ctx, tx, ev.GrantID, card, granted-ceiling); err != nil {
			return out, err
		}
		if _, err := tx.Exec(ctx, "UPDATE event_outcomes SET status='posted',reason='' WHERE event_id=$1", *releaseID); err != nil {
			return out, err
		}
	}
	out.Status = "posted"
	out.Position, err = post(ctx, tx, st, ev.ID, original, Totals{Currency: currency, Tender: ev.Amount, Liability: -ev.Amount})
	return out, err
}

func releaseGrant(ctx context.Context, tx pgx.Tx, grantID, cardID string, unused int64) error {
	_, err := tx.Exec(ctx, `WITH released AS (UPDATE grants SET released=true WHERE id=$1)
		UPDATE cards SET outstanding=outstanding-$3 WHERE id=$2`, grantID, cardID, unused)
	return err
}
