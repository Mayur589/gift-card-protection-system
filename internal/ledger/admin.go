package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

func (s *Service) AddStore(ctx context.Context, id, zone, firstDay string) error {
	location, err := time.LoadLocation(zone)
	if !ValidID(id) || err != nil || zone == "" || zone == "Local" {
		return ErrInvalid
	}
	return s.write(ctx, func(tx pgx.Tx) error {
		now, err := s.clock(ctx, tx)
		if err != nil {
			return err
		}
		if firstDay == "" {
			firstDay = previousDay(closeThrough(now, location), 1)
		}
		if _, err := time.Parse(Day, firstDay); err != nil || firstDay < "1900-01-01" || firstDay > now.In(location).Format(Day) {
			return ErrInvalid
		}
		_, err = tx.Exec(ctx, "INSERT INTO stores (id,zone,closed_through) VALUES ($1,$2,$3::date)", id, zone, previousDay(firstDay, -1))
		return err
	})
}

func (s *Service) Enroll(ctx context.Context, terminal Terminal, token string, key []byte) error {
	if !ValidID(terminal.ID) || !ValidID(terminal.Store) || !ValidID(terminal.Incarnation) ||
		!validToken(token) || (len(key) != 0 && parseDeviceKey(key) == nil) {
		return ErrInvalid
	}
	digest := tokenDigest(token)
	return s.write(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockStore(ctx, tx, terminal.Store); err != nil {
			return err
		}
		// Serialize enrollment of one identity even when callers propose different stores.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(84526601,hashtext($1))", terminal.ID); err != nil {
			return err
		}
		var priorStore string
		err := tx.QueryRow(ctx, "SELECT store_id FROM terminals WHERE id=$1 LIMIT 1", terminal.ID).Scan(&priorStore)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if priorStore != "" && priorStore != terminal.Store {
			return fmt.Errorf("%w: terminal belongs to another store", ErrConflict)
		}
		if _, err := tx.Exec(ctx, "UPDATE terminals SET active=false WHERE id=$1 AND active", terminal.ID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO terminals (id,incarnation,store_id,token_hash,device_key)
			VALUES ($1,$2,$3,$4,$5)`, terminal.ID, terminal.Incarnation, terminal.Store, digest[:], key)
		return err
	})
}

func (s *Service) Revoke(ctx context.Context, terminal Terminal) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockStore(ctx, tx, terminal.Store); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE terminals SET active=false, revoked=true
			WHERE id=$1 AND incarnation=$2 AND store_id=$3`, terminal.ID, terminal.Incarnation, terminal.Store)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return err
	})
}

func (s *Service) AddCard(ctx context.Context, id, currency string, balance, limit int64) error {
	if !ValidID(id) || !currencyPattern.MatchString(currency) || balance < 0 || balance > MaxAmount ||
		limit < 0 || limit > MaxAmount {
		return ErrInvalid
	}
	_, err := s.DB.Exec(ctx, "INSERT INTO cards (id,currency,balance,exposure_limit) VALUES ($1,$2,$3,$4)",
		id, currency, balance, limit)
	return err
}

func (s *Service) AddLoyalty(ctx context.Context, id string, balance int64) error {
	if !ValidID(id) || balance < 0 || balance > MaxAmount {
		return ErrInvalid
	}
	_, err := s.DB.Exec(ctx, "INSERT INTO loyalty VALUES ($1,$2)", id, balance)
	return err
}
