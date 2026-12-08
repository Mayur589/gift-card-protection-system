package ledger

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
)

type Position struct {
	Store    string `json:"store_id"`
	Position int64  `json:"position"`
}

type TotalRow struct {
	Store string `json:"store_id"`
	Day   string `json:"business_day"`
	Totals
}

type Snapshot struct {
	Version   int        `json:"version"`
	LedgerID  string     `json:"ledger_id"`
	Positions []Position `json:"positions"`
	Rows      []TotalRow `json:"rows"`
	Checksum  string     `json:"sha256"`
}

type ReplayResult struct {
	Positions    []Position    `json:"positions"`
	Live         string        `json:"live_sha256"`
	Full         string        `json:"full_sha256,omitempty"`
	Snapshot     string        `json:"snapshot_sha256,omitempty"`
	FullTime     time.Duration `json:"full_ns,omitempty"`
	SnapshotTime time.Duration `json:"snapshot_ns,omitempty"`
}

func fence(ctx context.Context, tx pgx.Tx) (string, []Position, error) {
	var id string
	if err := tx.QueryRow(ctx, "SELECT id::text FROM ledger_identity").Scan(&id); err != nil {
		return "", nil, err
	}
	rows, err := tx.Query(ctx, "SELECT id,position FROM stores ORDER BY id COLLATE \"C\"")
	if err != nil {
		return "", nil, err
	}
	positions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Position, error) {
		var pos Position
		err := row.Scan(&pos.Store, &pos.Position)
		return pos, err
	})
	return id, positions, err
}

const liveRows = `SELECT store_id,day::text,currency,sales,tender,liability FROM daily_totals
	ORDER BY store_id COLLATE "C",day,currency COLLATE "C"`
const rebuiltRows = `SELECT store_id,day::text,currency,sales,tender,liability FROM rebuilt_totals
	ORDER BY store_id COLLATE "C",day,currency COLLATE "C"`

func readTotals(ctx context.Context, tx pgx.Tx, query string) ([]TotalRow, error) {
	rows, err := tx.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (TotalRow, error) {
		var r TotalRow
		err := row.Scan(&r.Store, &r.Day, &r.Currency, &r.Sales, &r.Tender, &r.Liability)
		return r, err
	})
}

func checksum(rows []TotalRow) string {
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	for _, row := range rows {
		// Fixed-field structs of strings and int64s always encode successfully.
		_ = encoder.Encode(row)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func snapshotChecksum(snapshot Snapshot) string {
	snapshot.Checksum = ""
	hash := sha256.New()
	_ = json.NewEncoder(hash).Encode(snapshot)
	return hex.EncodeToString(hash.Sum(nil))
}

func (s *Service) SaveSnapshot(ctx context.Context, path string) error {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	id, positions, err := fence(ctx, tx)
	if err != nil {
		return err
	}
	rows, err := readTotals(ctx, tx, liveRows)
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	snapshot := Snapshot{Version: 1, LedgerID: id, Positions: positions, Rows: rows}
	snapshot.Checksum = snapshotChecksum(snapshot)
	return writeSnapshot(path, snapshot)
}

func writeSnapshot(path string, snapshot Snapshot) error {
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".ledger-snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	writer := bufio.NewWriter(file)
	if err := json.NewEncoder(writer).Encode(snapshot); err != nil {
		return err
	}
	if err := writer.Flush(); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func readSnapshot(path string) (Snapshot, error) {
	var snapshot Snapshot
	file, err := os.Open(path)
	if err != nil {
		return snapshot, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return snapshot, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return snapshot, errors.New("unexpected content after snapshot")
	}
	if snapshot.Version != 1 || snapshot.Checksum != snapshotChecksum(snapshot) {
		return snapshot, errors.New("invalid snapshot format or checksum")
	}
	return snapshot, nil
}

func buildProjection(ctx context.Context, tx pgx.Tx, snapshot *Snapshot, id string, positions []Position) (string, error) {
	if _, err := tx.Exec(ctx, "CREATE TEMP TABLE rebuilt_totals (LIKE daily_totals INCLUDING ALL) ON COMMIT PRESERVE ROWS"); err != nil {
		return "", err
	}
	var err error
	if snapshot == nil {
		_, err = tx.Exec(ctx, `INSERT INTO rebuilt_totals SELECT store_id,posting_day,currency,
			sum(sales),sum(tender),sum(liability) FROM postings GROUP BY store_id,posting_day,currency`)
	} else {
		err = replayTail(ctx, tx, *snapshot, id, positions)
	}
	if err != nil {
		return "", err
	}
	rows, err := readTotals(ctx, tx, rebuiltRows)
	return checksum(rows), err
}

func replayTail(ctx context.Context, tx pgx.Tx, snapshot Snapshot, id string, positions []Position) error {
	if snapshot.LedgerID != id {
		return errors.New("snapshot belongs to another ledger")
	}
	heads := make(map[string]int64, len(positions))
	for _, pos := range positions {
		heads[pos.Store] = pos.Position
	}
	floors := make(map[string]int64, len(snapshot.Positions))
	for _, pos := range snapshot.Positions {
		head, exists := heads[pos.Store]
		_, duplicate := floors[pos.Store]
		if !exists || duplicate || pos.Position < 0 || pos.Position > head {
			return errors.New("invalid snapshot ledger position")
		}
		floors[pos.Store] = pos.Position
	}
	for _, row := range snapshot.Rows {
		if _, exists := floors[row.Store]; !exists {
			return errors.New("snapshot row has no store position")
		}
	}
	_, err := tx.CopyFrom(ctx, pgx.Identifier{"rebuilt_totals"},
		[]string{"store_id", "day", "currency", "sales", "tender", "liability"},
		pgx.CopyFromSlice(len(snapshot.Rows), func(i int) ([]any, error) {
			row := snapshot.Rows[i]
			day, err := time.Parse(Day, row.Day)
			return []any{row.Store, day, row.Currency, row.Sales, row.Tender, row.Liability}, err
		}))
	if err != nil {
		return err
	}
	for _, pos := range positions {
		if pos.Position == floors[pos.Store] {
			continue
		}
		_, err := tx.Exec(ctx, `WITH tail AS (
			SELECT store_id,posting_day AS day,currency,sum(sales) AS sales,sum(tender) AS tender,
				sum(liability) AS liability FROM postings WHERE store_id=$1 AND position>$2 AND position<=$3
			GROUP BY store_id,posting_day,currency
		) INSERT INTO rebuilt_totals SELECT tail.store_id,tail.day,tail.currency,
			tail.sales+COALESCE(base.sales,0),tail.tender+COALESCE(base.tender,0),
			tail.liability+COALESCE(base.liability,0)
		FROM tail LEFT JOIN rebuilt_totals base USING (store_id,day,currency)
		ON CONFLICT (store_id,day,currency) DO UPDATE SET sales=excluded.sales,
			tender=excluded.tender,liability=excluded.liability`,
			pos.Store, floors[pos.Store], pos.Position)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) VerifyReplay(ctx context.Context, path string) (ReplayResult, error) {
	var result ReplayResult
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return result, err
	}
	defer tx.Rollback(ctx)
	id, positions, err := fence(ctx, tx)
	if err != nil {
		return result, err
	}
	result.Positions = positions
	live, err := readTotals(ctx, tx, liveRows)
	if err != nil {
		return result, err
	}
	result.Live = checksum(live)
	start := time.Now()
	result.Full, err = buildProjection(ctx, tx, nil, id, positions)
	result.FullTime = time.Since(start)
	if err != nil {
		return result, err
	}
	if path != "" {
		if _, err := tx.Exec(ctx, "DROP TABLE rebuilt_totals"); err != nil {
			return result, err
		}
		start := time.Now()
		snapshot, err := readSnapshot(path)
		if err != nil {
			return result, err
		}
		result.Snapshot, err = buildProjection(ctx, tx, &snapshot, id, positions)
		result.SnapshotTime = time.Since(start)
		if err != nil {
			return result, err
		}
	}
	if result.Live != result.Full || path != "" && result.Full != result.Snapshot {
		return result, errors.New("projection checksums differ")
	}
	return result, nil
}

func (s *Service) RestoreProjection(ctx context.Context, path string) (string, error) {
	var seed *Snapshot
	if path != "" {
		snapshot, err := readSnapshot(path)
		if err != nil {
			return "", err
		}
		seed = &snapshot
	}
	conn, err := s.DB.Acquire(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Release()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(cleanup, "DROP TABLE IF EXISTS pg_temp.rebuilt_totals"); err != nil {
			_ = conn.Conn().Close(cleanup)
		}
	}()
	build, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return "", err
	}
	defer build.Rollback(ctx)
	id, positions, err := fence(ctx, build)
	if err != nil {
		return "", err
	}
	sum, err := buildProjection(ctx, build, seed, id, positions)
	if err != nil {
		return "", err
	}
	if err := build.Commit(ctx); err != nil {
		return "", err
	}
	swap, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer swap.Rollback(ctx)
	if _, err := swap.Exec(ctx, "LOCK TABLE stores IN EXCLUSIVE MODE"); err != nil {
		return "", err
	}
	currentID, current, err := fence(ctx, swap)
	if err != nil {
		return "", err
	}
	if currentID != id || !reflect.DeepEqual(current, positions) {
		return "", fmt.Errorf("%w: ledger advanced during rebuild; retry during a quiet period", ErrConflict)
	}
	if _, err := swap.Exec(ctx, "DELETE FROM daily_totals; INSERT INTO daily_totals SELECT * FROM rebuilt_totals",
		pgx.QueryExecModeSimpleProtocol); err != nil {
		return "", err
	}
	return sum, swap.Commit(ctx)
}
