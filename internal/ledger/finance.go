package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type Report struct {
	StoreID        string     `json:"store_id"`
	Day            string     `json:"business_day"`
	Status         string     `json:"status"`
	Position       int64      `json:"ledger_position"`
	Totals         []Totals   `json:"totals"`
	AdjustmentsURL string     `json:"adjustments_url"`
	ClosedAt       *time.Time `json:"closed_at,omitempty"`
}

type Adjustment struct {
	EventID           string `json:"event_id"`
	SaleID            string `json:"sale_id,omitempty"`
	OriginalDay       string `json:"original_day"`
	OriginalTotalsURL string `json:"original_totals_url"`
	PostingDay        string `json:"posting_day"`
	Position          int64  `json:"ledger_position"`
	Totals
}

func previousDay(day string, n int) string {
	date, _ := time.Parse(Day, day)
	return date.AddDate(0, 0, n).Format(Day)
}

func closeThrough(now time.Time, zone *time.Location) string {
	local := now.In(zone)
	day := local.Format(Day)
	if local.Hour() >= 2 {
		return previousDay(day, -1)
	}
	// A fall-back transition can repeat a wall time preceding the cutoff.
	start, _ := local.ZoneBounds()
	before := start.Add(-time.Nanosecond).In(zone)
	if before.Format(Day) == day && before.Hour() >= 2 {
		return previousDay(day, -1)
	}
	return previousDay(day, -2)
}

func closeDue(ctx context.Context, tx pgx.Tx, st *storeState) error {
	through := closeThrough(st.now, st.zone)
	if through <= st.closed {
		return nil
	}
	// Each historical day is frozen exactly once, including days without sales.
	_, err := tx.Exec(ctx, `INSERT INTO closes (store_id, day, position, totals, closed_at)
		SELECT $1, d.day, $4, COALESCE(t.totals,'[]'), $5
		FROM (SELECT $2::date + n AS day FROM generate_series(1, $3::date-$2::date) AS n) d
		LEFT JOIN LATERAL (
			SELECT jsonb_agg(jsonb_build_object('currency', currency, 'net_sales', sales,
				'gift_card_tender', tender, 'gift_card_liability', liability) ORDER BY currency) AS totals
			FROM daily_totals WHERE store_id=$1 AND day=d.day
		) t ON true`, st.id, st.closed, through, st.position, st.now)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (store_id, day)
		SELECT store_id, day FROM closes WHERE store_id=$1 AND day > $2::date AND day <= $3::date`,
		st.id, st.closed, through)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE stores SET closed_through=$2::date WHERE id=$1", st.id, through)
	if err == nil {
		st.closed = through
	}
	return err
}

func (s *Service) CloseStore(ctx context.Context, id string) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		st, err := s.lockStore(ctx, tx, id)
		if err != nil {
			return err
		}
		return closeDue(ctx, tx, &st)
	})
}

func (s *Service) CloseAll(ctx context.Context) error {
	rows, err := s.DB.Query(ctx, "SELECT id FROM stores ORDER BY id")
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	var failures error
	for _, id := range ids {
		failures = errors.Join(failures, s.CloseStore(ctx, id))
	}
	return failures
}

func reportShell(store, day string) Report {
	return Report{StoreID: store, Day: day, Status: "open", Totals: []Totals{},
		AdjustmentsURL: fmt.Sprintf("/v1/stores/%s/business-days/%s/adjustments", store, day)}
}

func (s *Service) Report(ctx context.Context, store, day string) (Report, error) {
	report := reportShell(store, day)
	var raw []byte
	var closed bool
	// One statement gives Finance one PostgreSQL snapshot, including the close record.
	err := s.DB.QueryRow(ctx, `SELECT COALESCE(c.position,s.position), c.closed_at,
		COALESCE(c.totals, t.totals, '[]'), $2::date <= s.closed_through
		FROM stores s LEFT JOIN closes c ON c.store_id=s.id AND c.day=$2::date
		LEFT JOIN LATERAL (
			SELECT jsonb_agg(jsonb_build_object('currency', currency, 'net_sales', sales,
				'gift_card_tender', tender, 'gift_card_liability', liability) ORDER BY currency) AS totals
			FROM daily_totals WHERE store_id=s.id AND day=$2::date
		) t ON c.day IS NULL WHERE s.id=$1`, store, day).
		Scan(&report.Position, &report.ClosedAt, &raw, &closed)
	if errors.Is(err, pgx.ErrNoRows) {
		return report, ErrNotFound
	}
	if err != nil {
		return report, err
	}
	if report.ClosedAt != nil {
		report.Status = "closed"
	} else if closed {
		return report, ErrNotFound
	}
	report.AdjustmentsURL += fmt.Sprintf("?through=%d", report.Position)
	return report, json.Unmarshal(raw, &report.Totals)
}

func (s *Service) Adjustments(ctx context.Context, store, day string, after, through int64) ([]Adjustment, error) {
	rows, err := s.DB.Query(ctx, `SELECT p.event_id, COALESCE(e.sale_id,''), p.original_day::text, p.posting_day::text, p.position,
		p.currency, p.sales, p.tender, p.liability FROM postings p JOIN events e ON e.id=p.event_id
		WHERE p.store_id=$1 AND p.posting_day=$2::date AND p.posting_day <> p.original_day
		AND p.position>$3 AND p.position<=$4 ORDER BY p.position LIMIT 200`, store, day, after, through)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Adjustment, error) {
		var a Adjustment
		err := row.Scan(&a.EventID, &a.SaleID, &a.OriginalDay, &a.PostingDay, &a.Position, &a.Currency,
			&a.Sales, &a.Tender, &a.Liability)
		a.OriginalTotalsURL = fmt.Sprintf("/v1/stores/%s/business-days/%s/totals", store, a.OriginalDay)
		return a, err
	})
}

func (s *Service) DeliverOne(ctx context.Context, deliver func(context.Context, Report) error) (bool, error) {
	sent := false
	var deliveryErr error
	err := s.write(ctx, func(tx pgx.Tx) error {
		var store, day string
		var position int64
		var closed time.Time
		var raw []byte
		now, err := s.clock(ctx, tx)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT o.store_id, o.day::text, c.position, c.closed_at, c.totals
			FROM outbox o JOIN closes c USING (store_id, day) WHERE o.delivered_at IS NULL AND o.next_attempt_at<=$1
			ORDER BY o.next_attempt_at, o.day, o.store_id FOR UPDATE OF o SKIP LOCKED LIMIT 1`, now).
			Scan(&store, &day, &position, &closed, &raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		report := reportShell(store, day)
		report.Status, report.Position, report.ClosedAt = "closed", position, &closed
		report.AdjustmentsURL += fmt.Sprintf("?through=%d", position)
		if err := json.Unmarshal(raw, &report.Totals); err != nil {
			return err
		}
		if err := s.confirmDurability(ctx, tx); err != nil {
			return err
		}
		deliveryErr = deliver(ctx, report)
		if deliveryErr != nil {
			_, err = tx.Exec(ctx, `UPDATE outbox SET attempts=attempts+1,
				next_attempt_at=$3::timestamptz + make_interval(secs => LEAST(300,1 << LEAST(attempts,9)))
				WHERE store_id=$1 AND day=$2::date`, store, day, now)
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE outbox SET delivered_at=clock_timestamp() WHERE store_id=$1 AND day=$2::date", store, day)
		sent = err == nil
		return err
	})
	return sent && err == nil, errors.Join(err, deliveryErr)
}
