package httpapi

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"giftcardledger/internal/ledger"
)

type API struct {
	Ledger       *ledger.Service
	FinanceToken string
}

func (a API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := a.Ledger.DB.Ping(r.Context()); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/event-batches", a.batch)
	mux.HandleFunc("POST /v1/gift-card-authorizations", a.authorize)
	mux.HandleFunc("GET /v1/terminals/{terminalId}/allowances", a.allowances)
	mux.HandleFunc("GET /v1/stores/{storeId}/business-days/{day}/totals", a.report)
	mux.HandleFunc("GET /v1/stores/{storeId}/business-days/{day}/adjustments", a.adjustments)
	return mux
}

func (a API) batch(w http.ResponseWriter, r *http.Request) {
	terminal, err := a.Ledger.Authenticate(r.Context(), bearer(r))
	if err != nil {
		fail(w, err)
		return
	}
	var body struct {
		Store       string         `json:"store_id"`
		Terminal    string         `json:"terminal_id"`
		Incarnation string         `json:"incarnation"`
		Events      []ledger.Event `json:"events"`
	}
	if !decode(w, r, &body) {
		return
	}
	if body.Store != terminal.Store || body.Terminal != terminal.ID || body.Incarnation != terminal.Incarnation {
		fail(w, ledger.ErrUnauthorized)
		return
	}
	out, err := a.Ledger.Ingest(r.Context(), terminal, body.Events)
	respond(w, map[string]any{"outcomes": out}, err)
}

func (a API) authorize(w http.ResponseWriter, r *http.Request) {
	terminal, err := a.Ledger.Authenticate(r.Context(), bearer(r))
	if err != nil {
		fail(w, err)
		return
	}
	var body ledger.Authorization
	if !decode(w, r, &body) {
		return
	}
	out, err := a.Ledger.Authorize(r.Context(), terminal, body)
	respond(w, out, err)
}

func (a API) allowances(w http.ResponseWriter, r *http.Request) {
	terminal, err := a.Ledger.Authenticate(r.Context(), bearer(r))
	if err != nil {
		fail(w, err)
		return
	}
	if terminal.ID != r.PathValue("terminalId") {
		fail(w, ledger.ErrUnauthorized)
		return
	}
	grants, key, err := a.Ledger.Allowances(r.Context(), terminal)
	if grants == nil {
		grants = []ledger.Grant{}
	}
	respond(w, map[string]any{"incarnation": terminal.Incarnation, "allowances": grants, "device_key": key}, err)
}

func (a API) report(w http.ResponseWriter, r *http.Request) {
	store, day, ok := a.finance(w, r)
	if !ok {
		return
	}
	report, err := a.Ledger.Report(r.Context(), store, day)
	respond(w, report, err)
}

func (a API) adjustments(w http.ResponseWriter, r *http.Request) {
	store, day, ok := a.finance(w, r)
	if !ok {
		return
	}
	after, err := queryPosition(r, "after", 0)
	if err != nil {
		fail(w, err)
		return
	}
	through, err := queryPosition(r, "through", math.MaxInt64)
	if err != nil {
		fail(w, err)
		return
	}
	report, err := a.Ledger.Report(r.Context(), store, day)
	if err != nil {
		fail(w, err)
		return
	}
	through = min(through, report.Position)
	adjustments, err := a.Ledger.Adjustments(r.Context(), store, day, after, through)
	if adjustments == nil {
		adjustments = []ledger.Adjustment{}
	}
	respond(w, map[string]any{"adjustments": adjustments, "through": through}, err)
}

func queryPosition(r *http.Request, name string, fallback int64) (int64, error) {
	value := r.URL.Query().Get(name)
	if value == "" {
		return fallback, nil
	}
	pos, err := strconv.ParseInt(value, 10, 64)
	if err != nil || pos < 0 {
		return 0, ledger.ErrInvalid
	}
	return pos, nil
}

func (a API) finance(w http.ResponseWriter, r *http.Request) (string, string, bool) {
	actual, expected := sha256.Sum256([]byte(bearer(r))), sha256.Sum256([]byte(a.FinanceToken))
	if a.FinanceToken == "" || subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
		fail(w, ledger.ErrUnauthorized)
		return "", "", false
	}
	store, day := r.PathValue("storeId"), r.PathValue("day")
	if _, err := time.Parse(ledger.Day, day); err != nil || day < "1900-01-01" || !ledger.ValidID(store) {
		fail(w, ledger.ErrInvalid)
		return "", "", false
	}
	return store, day, true
}

func bearer(r *http.Request) string {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if token == r.Header.Get("Authorization") {
		return ""
	}
	return token
}

func decode(w http.ResponseWriter, r *http.Request, body any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(body); err != nil {
		fail(w, ledger.ErrInvalid)
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		fail(w, ledger.ErrInvalid)
		return false
	}
	return true
}

func respond(w http.ResponseWriter, value any, err error) {
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("response: %v", err)
	}
}

func fail(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ledger.ErrInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, ledger.ErrUnauthorized):
		status = http.StatusUnauthorized
	case errors.Is(err, ledger.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ledger.ErrConflict):
		status = http.StatusConflict
	default:
		log.Printf("request failed: %v", err)
	}
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": http.StatusText(status)})
}
