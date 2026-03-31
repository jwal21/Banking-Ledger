package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// An in-memory, event-driven ledger service.

// - models accounts and money movements clearly
// - uses double-entry bookkeeping rules
// - supports idempotent payment requests
// - keeps an immutable event log
// - designed with concurrency safety in mind

type AccountType string

const (
	Asset     AccountType = "ASSET"
	Liability AccountType = "LIABILITY"
)

type Account struct {
	ID      string      `json:"id"`
	Owner   string      `json:"owner"`
	Type    AccountType `json:"type"`
	Balance int64       `json:"balance_pence"`
}

type Entry struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount_pence"` // + credit, - debit
}

type EventType string

const (
	AccountOpened EventType = "ACCOUNT_OPENED"
	MoneyMoved    EventType = "MONEY_MOVED"
)

type Event struct {
	ID             string    `json:"id"`
	Type           EventType `json:"type"`
	OccurredAt     time.Time `json:"occurred_at"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	Payload        any       `json:"payload"`
}

type OpenAccountPayload struct {
	Account Account `json:"account"`
}

type TransferPayload struct {
	Reference string  `json:"reference"`
	Entries   []Entry `json:"entries"`
}

type Ledger struct {
	mu               sync.RWMutex
	accounts         map[string]*Account
	events           []Event
	processedRequest map[string]string // idempotency key -> event id
}

func NewLedger() *Ledger {
	return &Ledger{
		accounts:         make(map[string]*Account),
		events:           make([]Event, 0),
		processedRequest: make(map[string]string),
	}
}

func (l *Ledger) OpenAccount(id, owner string, accountType AccountType) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	id = strings.TrimSpace(id)
	owner = strings.TrimSpace(owner)
	if id == "" || owner == "" {
		return errors.New("account id and owner must be provided")
	}
	if _, exists := l.accounts[id]; exists {
		return fmt.Errorf("account %s already exists", id)
	}

	acct := &Account{
		ID:      id,
		Owner:   owner,
		Type:    accountType,
		Balance: 0,
	}
	l.accounts[id] = acct

	l.events = append(l.events, Event{
		ID:         newEventID(),
		Type:       AccountOpened,
		OccurredAt: time.Now().UTC(),
		Payload: OpenAccountPayload{
			Account: *acct,
		},
	})

	return nil
}

func (l *Ledger) Transfer(idempotencyKey, reference string, entries []Entry) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	idempotencyKey = strings.TrimSpace(idempotencyKey)
	reference = strings.TrimSpace(reference)

	if idempotencyKey == "" {
		return "", errors.New("idempotency key is required")
	}
	if reference == "" {
		return "", errors.New("reference is required")
	}
	if len(entries) < 2 {
		return "", errors.New("transfer must contain at least two ledger entries")
	}
	if existingEventID, ok := l.processedRequest[idempotencyKey]; ok {
		return existingEventID, nil
	}

	var total int64
	for _, entry := range entries {
		acct, exists := l.accounts[entry.AccountID]
		if !exists {
			return "", fmt.Errorf("account %s does not exist", entry.AccountID)
		}
		if entry.Amount == 0 {
			return "", errors.New("entry amount cannot be zero")
		}

		// Basic insufficient funds check for asset accounts when debiting.
		if acct.Type == Asset && entry.Amount < 0 && acct.Balance+entry.Amount < 0 {
			return "", fmt.Errorf("insufficient funds in account %s", acct.ID)
		}
		total += entry.Amount
	}

	if total != 0 {
		return "", errors.New("entries must balance to zero")
	}

	for _, entry := range entries {
		l.accounts[entry.AccountID].Balance += entry.Amount
	}

	eventID := newEventID()
	l.events = append(l.events, Event{
		ID:             eventID,
		Type:           MoneyMoved,
		OccurredAt:     time.Now().UTC(),
		IdempotencyKey: idempotencyKey,
		Payload: TransferPayload{
			Reference: reference,
			Entries:   entries,
		},
	})
	l.processedRequest[idempotencyKey] = eventID

	return eventID, nil
}

func (l *Ledger) GetAccount(id string) (Account, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	acct, ok := l.accounts[id]
	if !ok {
		return Account{}, fmt.Errorf("account %s not found", id)
	}
	return *acct, nil
}

func (l *Ledger) AccountsSnapshot() []Account {
	l.mu.RLock()
	defer l.mu.RUnlock()

	accounts := make([]Account, 0, len(l.accounts))
	for _, acct := range l.accounts {
		accounts = append(accounts, *acct)
	}
	sort.Slice(accounts, func(i, j int) bool {
		return accounts[i].ID < accounts[j].ID
	})
	return accounts
}

func (l *Ledger) EventsSnapshot() []Event {
	l.mu.RLock()
	defer l.mu.RUnlock()

	events := make([]Event, len(l.events))
	copy(events, l.events)
	return events
}

func newEventID() string {
	return fmt.Sprintf("evt_%d", time.Now().UnixNano())
}

func mustJSON(label string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		panic(err)
	}
	fmt.Printf("\n%s\n%s\n", label, string(b))
}

func main() {
	ledger := NewLedger()

	// Open customer and internal settlement accounts.
	must(ledger.OpenAccount("cust_alice", "Alice", Asset))
	must(ledger.OpenAccount("cust_bob", "Bob", Asset))
	must(ledger.OpenAccount("bank_settlement", "Bank Settlement", Liability))

	// Fund Alice from the bank settlement account.
	_, err := ledger.Transfer(
		"seed-alice-001",
		"Initial funding for Alice",
		[]Entry{
			{AccountID: "cust_alice", Amount: 100_00},
			{AccountID: "bank_settlement", Amount: -100_00},
		},
	)
	must(err)

	// Alice sends Bob £25.50.
	eventID, err := ledger.Transfer(
		"payment-001",
		"Alice pays Bob for lunch",
		[]Entry{
			{AccountID: "cust_alice", Amount: -25_50},
			{AccountID: "cust_bob", Amount: 25_50},
		},
	)
	must(err)
	fmt.Println("\nProcessed payment event:", eventID)

	// Same request repeated -> idempotent, no duplicate movement.
	replayedEventID, err := ledger.Transfer(
		"payment-001",
		"Alice pays Bob for lunch",
		[]Entry{
			{AccountID: "cust_alice", Amount: -25_50},
			{AccountID: "cust_bob", Amount: 25_50},
		},
	)
	must(err)
	fmt.Println("Replayed payment event:", replayedEventID)

	mustJSON("Accounts snapshot", ledger.AccountsSnapshot())
	mustJSON("Event log", ledger.EventsSnapshot())
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
