# recon

A Go library for financial reconciliation. Feed it two sources of records — a bank statement and an internal ledger, two payment processors, a general ledger and a sub-ledger — and it tells you what matched, what matched with tolerance, and what broke.

## Install

```
go get github.com/nischal20/recon
```

## Concepts

| Term | Meaning |
|---|---|
| **Source** | An ordered stream of `Record`s (CSV file, SQL cursor, in-memory slice) |
| **Record** | One row: a stable `ID`, an `Amount` in minor units, a `Date`, and free-form `Attrs` |
| **Key** | The value two records must share to be match candidates (e.g. a payment reference) |
| **Match** | A confirmed 1-to-1 pairing; `Exact=true` when no tolerance slack was used |
| **GroupMatch** | A many-to-one pairing (e.g. three sub-payments matching one invoice) |
| **Break** | An unmatched record, categorised by reason for human review |

## Quick start

### CSV example

**bank.csv**
```
txn_id,units,date,ref
B001,10000,2024-01-15T00:00:00Z,INV-42
B002,25050,2024-01-16T00:00:00Z,INV-43
B003,500,2024-01-17T00:00:00Z,INV-44
```

**ledger.csv**
```
entry_id,units,date,ref
L001,10000,2024-01-15T00:00:00Z,INV-42
L002,25000,2024-01-16T00:00:00Z,INV-43
L003,999,2024-01-18T00:00:00Z,INV-99
```

```go
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/nischal20/recon"
)

func main() {
	bankFile, _ := os.Open("bank.csv")
	ledgerFile, _ := os.Open("ledger.csv")

	colMap := recon.CSVColumnMap{
		ID:         "txn_id",   // overridden per-source below
		Units:      "units",
		FixedScale: 2,          // cents; no Scale column in these files
		Date:       "date",
		Attrs:      []string{"ref"},
	}

	bankSrc, err := recon.NewCSVSource(bankFile, colMap)
	if err != nil {
		return fmt.Errorf("open bank source: %w", err)
	}

	ledgerColMap := colMap
	ledgerColMap.ID = "entry_id"
	ledgerSrc, err := recon.NewCSVSource(ledgerFile, ledgerColMap)
	if err != nil {
		return fmt.Errorf("open ledger source: %w", err)
	}

	m := recon.New(
		recon.WithKey(func(r recon.Record) recon.Key {
			return recon.Key(r.Attrs["ref"])
		}),
		recon.WithAmountTolerance(recon.Amount{Units: 100, Scale: 2}), // ±$1.00
		recon.WithDateWindow(48*time.Hour),
	)

	result, err := m.Reconcile(context.Background(), bankSrc, ledgerSrc)
	if err != nil {
		return fmt.Errorf("reconcile: %w", err)
	}

	fmt.Printf("Matched: %d\n", len(result.Matched))
	for _, m := range result.Matched {
		fmt.Printf("  %-6s <-> %-6s  exact=%v\n", m.Source.ID, m.Target.ID, m.Exact)
	}

	fmt.Printf("\nBreaks: %d\n", len(result.Breaks))
	for _, b := range result.Breaks {
		side := "source"
		if b.Side == recon.SideTarget {
			side = "target"
		}
		fmt.Printf("  [%s] %s  reason=%v\n", side, b.Record.ID, b.Reason)
	}
}
```

**Output:**
```
Matched: 2
  B001   <-> L001    exact=true
  B002   <-> L002    exact=false   ← within ±$1.00 tolerance

Breaks: 2
  [source] B003  reason=0          ← MissingCounterparty: INV-44 not in ledger
  [target] L003  reason=0          ← MissingCounterparty: INV-99 not in bank
```

## Sources

### CSV

```go
src, err := recon.NewCSVSource(r io.Reader, recon.CSVColumnMap{
    ID:         "col_name",   // required
    Units:      "col_name",   // required; int64 minor units
    Scale:      "col_name",   // omit when FixedScale is set
    FixedScale: 2,            // used when all rows share one scale
    Date:       "col_name",   // required
    DateLayout: "2006-01-02", // defaults to time.RFC3339
    Attrs:      []string{"ref", "counterparty"}, // extra columns for KeyFunc
})
```

If the reader also implements `io.Closer`, `Close` is forwarded automatically.

### SQL

```go
rows, _ := db.QueryContext(ctx, `
    SELECT id, amount_units, created_at, currency, ref
    FROM bank_transactions
    WHERE settled_at >= '2024-01-01'
`)
src := recon.NewSQLSource(rows, func(rows *sql.Rows) (recon.Record, error) {
    var id, currency, ref string
    var units int64
    var date time.Time
    if err := rows.Scan(&id, &units, &date, &currency, &ref); err != nil {
        return recon.Record{}, err
    }
    return recon.Record{
        ID:     id,
        Amount: recon.Amount{Units: units, Scale: 2, Currency: currency},
        Date:   date,
        Attrs:  map[string]string{"ref": ref},
    }, nil
})
```

### DB example: bank vs ledger

```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "time"

    _ "github.com/lib/pq"
    "github.com/nischal20/recon"
)

func main() {
    db, err := sql.Open("postgres", "postgres://user:pass@localhost/finance?sslmode=disable")
    if err != nil {
        panic(err)
    }
    defer db.Close()

    ctx := context.Background()

    bankRows, err := db.QueryContext(ctx, `
        SELECT id, amount_units, settled_at, currency, payment_ref
        FROM bank_transactions
        WHERE settled_at >= '2024-01-01'
    `)
    if err != nil {
        panic(err)
    }

    ledgerRows, err := db.QueryContext(ctx, `
        SELECT id, amount_units, posted_at, currency, payment_ref
        FROM ledger_entries
        WHERE posted_at >= '2024-01-01'
    `)
    if err != nil {
        panic(err)
    }

    scanner := func(rows *sql.Rows) (recon.Record, error) {
        var id, currency, ref string
        var units int64
        var date time.Time
        if err := rows.Scan(&id, &units, &date, &currency, &ref); err != nil {
            return recon.Record{}, err
        }
        return recon.Record{
            ID:     id,
            Amount: recon.Amount{Units: units, Scale: 2, Currency: currency},
            Date:   date,
            Attrs:  map[string]string{"ref": ref},
        }, nil
    }

    bankSrc   := recon.NewSQLSource(bankRows, scanner)
    ledgerSrc := recon.NewSQLSource(ledgerRows, scanner)

    m := recon.New(
        recon.WithKey(func(r recon.Record) recon.Key {
            return recon.Key(r.Attrs["ref"])
        }),
        recon.WithAmountTolerance(recon.Amount{Units: 100, Scale: 2}), // ±1.00
        recon.WithDateWindow(48*time.Hour),
        recon.WithOnRowError(func(side recon.Side, err error) {
            fmt.Printf("bad row on side %v: %v\n", side, err)
        }),
    )

    result, err := m.Reconcile(ctx, bankSrc, ledgerSrc)
    if err != nil {
        panic(err)
    }

    fmt.Printf("Matched: %d\n", len(result.Matched))
    for _, match := range result.Matched {
        exact := "approx"
        if match.Exact {
            exact = "exact "
        }
        fmt.Printf("  [%s] %s <-> %s\n", exact, match.Source.ID, match.Target.ID)
    }

    fmt.Printf("\nBreaks: %d\n", len(result.Breaks))
    for _, b := range result.Breaks {
        side := "bank  "
        if b.Side == recon.SideTarget {
            side = "ledger"
        }
        fmt.Printf("  [%s] %s  reason=%s\n", side, b.Record.ID, b.Reason)
    }
}
```

For large tables (millions of rows), use `ReconcileSorted` with `ORDER BY` on the key column to keep memory usage O(unmatched) instead of O(total):

```go
bankRows, _ := db.QueryContext(ctx, `
    SELECT id, amount_units, settled_at, currency, payment_ref
    FROM bank_transactions
    WHERE settled_at >= '2024-01-01'
    ORDER BY UPPER(TRIM(payment_ref))   -- must match what KeyFunc produces
`)
ledgerRows, _ := db.QueryContext(ctx, `
    SELECT id, amount_units, posted_at, currency, payment_ref
    FROM ledger_entries
    WHERE posted_at >= '2024-01-01'
    ORDER BY UPPER(TRIM(payment_ref))
`)

result, err := m.ReconcileSorted(ctx, bankSrc, ledgerSrc)
```

### In-memory slice

```go
src := recon.NewSliceSource([]recon.Record{
    {ID: "1", Amount: recon.Amount{Units: 1000, Scale: 2}, Date: time.Now()},
})
```

## Memory: `Reconcile` vs `ReconcileSorted`

| | `Reconcile` | `ReconcileSorted` |
|---|---|---|
| Memory | O(all records) | O(unmatched records) |
| Input requirement | any order | sorted by key, no duplicate keys |
| Duplicate detection | yes | caller's responsibility |
| MANUAL priority | before key matching | after key matching |
| Use when | small datasets, CSV files, duplicate detection needed | large datasets (SQL with `ORDER BY`, pre-sorted ETL) |

At 10M records with a 99% match rate, `ReconcileSorted` holds ~100K records in memory instead of 10M.

**SQL (sorted):**
```go
rows, _ := db.QueryContext(ctx, `
    SELECT id, units, created_at, ref
    FROM payments
    ORDER BY UPPER(TRIM(ref))   -- must match the key produced by KeyFunc + RefNormalizer
`)
src := recon.NewSQLSource(rows, mapper)
result, err := m.ReconcileSorted(ctx, src, tgt)
```

**CSV (sorted):** pre-sort the file before passing it in, or use a `sort` step in your ETL pipeline.

`ReconcileSorted` will silently produce wrong results if the input is not sorted — wrong order is not detected. Add a check in your pipeline if the sort step can fail silently.

## Options

| Option | Default | Description |
|---|---|---|
| `WithKey(fn)` | — | Primary match key; records returning `""` are excluded from keyed matching |
| `WithAmountTolerance(max)` | exact | Allow `\|src−tgt\|` up to `max` |
| `WithDateWindow(d)` | disabled | Allow dates within `d` of each other |
| `WithRefNormalizer(fn)` | none | Applied to every key after `KeyFunc` (e.g. trim + uppercase) |
| `WithDateNormalizer(fn)` | none | Applied to every `Record.Date` during load; use `UTCDate()` to fix timezone mismatches |
| `WithSignFlip(side)` | none | Negate amounts on one side before matching |
| `WithSignFlipFn(side, fn)` | none | Negate amounts on one side only for records where `fn` returns true (e.g. debit rows only) |
| `WithOnRowError(fn)` | abort | Called for each malformed row; when set, bad rows are skipped instead of aborting the run |
| `WithGrouping(side, keyFn, sumFn)` | disabled | Many-to-one matching |
| `WithManualMatches(pairs)` | none | Force specific pairings before key-based passes |

`FintechDefaults()` returns `[WithAmountTolerance(1 unit at scale 2), WithDateWindow(24h), WithRefNormalizer(trim+uppercase)]`.

`UTCDate()` returns a `DateNormalizer` that strips time-of-day and forces UTC — use it when one system stores IST dates and the other stores UTC.

**`Amount.Currency`** — always set `Currency` on amounts when working with multi-currency data. The engine treats an empty currency and a non-empty currency as a mismatch (`ReasonCurrencyMismatch`). ISO 4217 strings ("INR", "USD") are recommended.

**`BreakReason.String()`** — all break reasons have stable string names (`"AmountMismatch"`, `"CurrencyMismatch"`, etc.) safe to store in a database across library versions. Do not store the raw integer value.

## Break reasons

| Constant | Meaning |
|---|---|
| `ReasonMissingCounterparty` | No candidate found on the other side |
| `ReasonAmountMismatch` | Candidate found but amount outside tolerance |
| `ReasonOutOfDateWindow` | Candidate found but date outside window |
| `ReasonDuplicate` | Same key seen twice on the same side |
| `ReasonPartialFill` | Group sum does not equal the single's amount |
| `ReasonOrphanMember` | Group member's key matches no single |
| `ReasonScaleMismatch` | Amount scales disagree between the two records |

## Many-to-one matching

```go
m := recon.New(
    recon.WithKey(func(r recon.Record) recon.Key {
        return recon.Key(r.Attrs["invoice_id"])
    }),
    recon.WithGrouping(
        recon.SideSource, // source has many sub-payments; target has one invoice
        func(r recon.Record) recon.Key { return recon.Key(r.Attrs["invoice_id"]) },
        recon.DefaultSumFunc,
    ),
)
```
