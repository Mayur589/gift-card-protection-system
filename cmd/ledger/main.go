package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata"

	"giftcardledger/internal/httpapi"
	"giftcardledger/internal/ledger"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: ledger {migrate|serve|worker|add-store|enroll|revoke|add-card|add-loyalty|issue-grant|close|snapshot|verify-replay|restore}")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return err
	}
	config.ConnConfig.RuntimeParams["synchronous_commit"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return err
	}
	defer pool.Close()
	service := &ledger.Service{DB: pool, RequiredStandby: os.Getenv("REQUIRED_SYNC_STANDBY")}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	var action func() error
	switch args[0] {
	case "migrate":
		action = func() error { return service.Migrate(ctx) }
	case "serve":
		listen := flags.String("listen", ":8080", "HTTP listen address behind HTTPS proxy")
		action = func() error { return serve(ctx, service, *listen) }
	case "worker":
		interval := flags.Duration("interval", 15*time.Second, "close and delivery polling interval")
		snapshot := flags.String("snapshot", "", "path on the archive mount for the latest snapshot")
		snapshotEvery := flags.Duration("snapshot-every", time.Hour, "snapshot interval")
		action = func() error { return worker(ctx, service, *interval, *snapshot, *snapshotEvery) }
	case "add-store":
		id := flags.String("id", "", "store ID")
		zone := flags.String("zone", "", "IANA time zone")
		first := flags.String("first-day", "", "first business day, default earliest open day")
		action = func() error { return service.AddStore(ctx, *id, *zone, *first) }
	case "enroll":
		id, incarnation, store := terminalFlags(flags)
		key := flags.String("device-key", "", "base64-encoded DER device P-256 public key")
		action = func() error {
			raw, err := base64.StdEncoding.DecodeString(*key)
			if err != nil {
				return err
			}
			if *key == "" {
				raw = nil
			}
			return service.Enroll(ctx, terminal(*id, *incarnation, *store), os.Getenv("TERMINAL_TOKEN"), raw)
		}
	case "revoke":
		id, incarnation, store := terminalFlags(flags)
		action = func() error { return service.Revoke(ctx, terminal(*id, *incarnation, *store)) }
	case "add-card":
		id := flags.String("id", "", "card ID")
		currency := flags.String("currency", "", "currency code")
		balance := flags.Int64("balance", 0, "initial balance in minor units")
		limit := flags.Int64("limit", 0, "permitted deficit in minor units")
		action = func() error { return service.AddCard(ctx, *id, *currency, *balance, *limit) }
	case "add-loyalty":
		id := flags.String("id", "", "loyalty account ID")
		balance := flags.Int64("balance", 0, "opening points")
		action = func() error { return service.AddLoyalty(ctx, *id, *balance) }
	case "issue-grant":
		id, incarnation, store := terminalFlags(flags)
		grant := flags.String("grant", "", "stable grant ID")
		card := flags.String("card", "", "card ID")
		amount := flags.Int64("amount", 0, "grant in minor units")
		action = func() error { return service.Issue(ctx, terminal(*id, *incarnation, *store), *grant, *card, *amount) }
	case "close":
		action = func() error { return service.CloseAll(ctx) }
	case "snapshot", "verify-replay", "restore":
		path := flags.String("snapshot", "", "snapshot file (omit for full replay)")
		action = func() error {
			switch args[0] {
			case "snapshot":
				if *path == "" {
					return ledger.ErrInvalid
				}
				return service.SaveSnapshot(ctx, *path)
			case "verify-replay":
				result, err := service.VerifyReplay(ctx, *path)
				return errors.Join(err, json.NewEncoder(os.Stdout).Encode(result))
			default:
				checksum, err := service.RestoreProjection(ctx, *path)
				if err == nil {
					fmt.Println(checksum)
				}
				return err
			}
		}
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return ledger.ErrInvalid
	}
	return action()
}

func terminalFlags(flags *flag.FlagSet) (id, incarnation, store *string) {
	return flags.String("terminal", "", "terminal ID"), flags.String("incarnation", "", "terminal incarnation"),
		flags.String("store", "", "store ID")
}

func terminal(id, incarnation, store string) ledger.Terminal {
	return ledger.Terminal{ID: id, Incarnation: incarnation, Store: store}
}

func serve(ctx context.Context, service *ledger.Service, listen string) error {
	finance := os.Getenv("FINANCE_TOKEN")
	if len(finance) < 32 {
		return errors.New("FINANCE_TOKEN must contain at least 32 characters")
	}
	server := &http.Server{
		Addr: listen, Handler: httpapi.API{Ledger: service, FinanceToken: finance}.Handler(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second,
		WriteTimeout: 45 * time.Second, IdleTimeout: time.Minute,
	}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	log.Printf("ledger API listening on %s", listen)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}

func worker(ctx context.Context, service *ledger.Service, interval time.Duration, snapshot string, snapshotEvery time.Duration) error {
	if interval <= 0 || snapshotEvery <= 0 {
		return ledger.ErrInvalid
	}
	deliver, err := financeSink()
	if err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var nextSnapshot time.Time
	for {
		if err := service.CloseAll(ctx); err != nil {
			log.Printf("close: %v", err)
		}
		if deliver != nil {
			for range 100 {
				sent, err := service.DeliverOne(ctx, deliver)
				if err != nil {
					log.Printf("finance delivery will retry: %v", err)
				}
				if err != nil || !sent {
					break
				}
			}
		}
		if snapshot != "" && time.Now().After(nextSnapshot) {
			if err := service.SaveSnapshot(ctx, snapshot); err != nil {
				log.Printf("snapshot: %v", err)
			} else {
				nextSnapshot = time.Now().Add(snapshotEvery)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func financeSink() (func(context.Context, ledger.Report) error, error) {
	endpoint := os.Getenv("FINANCE_REPORT_URL")
	if endpoint == "" {
		return nil, nil
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil {
		return nil, errors.New("FINANCE_REPORT_URL must be an HTTPS endpoint")
	}
	client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return func(ctx context.Context, report ledger.Report) error {
		body, err := json.Marshal(report)
		if err != nil {
			return err
		}
		request, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", report.StoreID+"/"+report.Day)
		if token := os.Getenv("FINANCE_REPORT_TOKEN"); token != "" {
			request.Header.Set("Authorization", "Bearer "+token)
		}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			return fmt.Errorf("finance endpoint returned %d", response.StatusCode)
		}
		return nil
	}, nil
}
