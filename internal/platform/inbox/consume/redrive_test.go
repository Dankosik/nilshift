package inbox

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/configerr"
)

type stubTx struct {
	pgx.Tx
	queryRow func(ctx context.Context, sql string, args ...any) pgx.Row
	exec     func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *stubTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.queryRow(ctx, sql, args...)
}

func (s *stubTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return s.exec(ctx, sql, args...)
}

type stubRow struct {
	scan func(dest ...any) error
}

func (r stubRow) Scan(dest ...any) error { return r.scan(dest...) }

func TestRedriveTxValidationAndClosedStates(t *testing.T) {
	noopApply := Handler{consumer: "audit", apply: func(context.Context, pgx.Tx, Delivery, *event.Identity) error { return nil }}
	id := uuid.NewV7()

	if err := RedriveTx(t.Context(), &stubTx{}, uuid.Nil(), noopApply); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil uuid returned %v, want ErrInvalid", err)
	}
	if err := RedriveTx(t.Context(), &stubTx{}, id, Handler{}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil apply returned %v, want ErrAssembly", err)
	}
	if err := RedriveTx(t.Context(), nil, id, noopApply); !errors.Is(err, ErrAccess) {
		t.Fatalf("nil tx returned %v, want ErrAccess", err)
	}

	t.Run("not_found", func(t *testing.T) {
		tx := &stubTx{
			queryRow: func(context.Context, string, ...any) pgx.Row {
				return stubRow{scan: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		if err := RedriveTx(t.Context(), tx, id, noopApply); !errors.Is(err, ErrQuarantineNotFound) {
			t.Fatalf("missing row returned %v, want ErrQuarantineNotFound", err)
		}
	})

	for _, closedState := range []string{"resolved_redriven", "resolved_discarded", "unknown"} {
		t.Run("closed_"+closedState, func(t *testing.T) {
			called := false
			tx := &stubTx{
				queryRow: func(context.Context, string, ...any) pgx.Row {
					return stubRow{scan: func(dest ...any) error {
						vals := []any{"audit", "ORDERS", "g1", uint64(1), "orders.drafted.v1", []byte(nil), "", "", closedState, ""}
						for i, v := range vals {
							switch dst := dest[i].(type) {
							case *string:
								if s, ok := v.(string); ok {
									*dst = s
								}
							case *uint64:
								if n, ok := v.(uint64); ok {
									*dst = n
								}
							case *[]byte:
								if b, ok := v.([]byte); ok {
									*dst = b
								}
							}
						}
						return nil
					}}
				},
			}
			err := RedriveTx(t.Context(), tx, id, Handler{consumer: "audit", apply: func(context.Context, pgx.Tx, Delivery, *event.Identity) error {
				called = true
				return nil
			}})
			if !errors.Is(err, ErrQuarantineClosed) || called {
				t.Fatalf("closed state %s returned err=%v called=%t, want ErrQuarantineClosed/false", closedState, err, called)
			}
		})
	}

	t.Run("wrong_consumer", func(t *testing.T) {
		o := event.Occurrence{Entity: "order-1", Revision: 1, OccurredAt: time.Now().UTC()}
		msg, err := event.Subject("orders.drafted.v1").Encode(uuid.NewV7().String(), o, []byte("ok"))
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := event.Parse(msg)
		if err != nil {
			t.Fatal(err)
		}
		called := false
		tx := &stubTx{
			queryRow: func(context.Context, string, ...any) pgx.Row {
				return stubRow{scan: func(dest ...any) error {
					vals := []any{"other.consumer", "ORDERS", "g1", uint64(1), msg.Subject, msg.Data, parsed.DigestHex(), parsed.ID, investigating, ""}
					for i, v := range vals {
						switch dst := dest[i].(type) {
						case *string:
							if s, ok := v.(string); ok {
								*dst = s
							}
						case *uint64:
							if n, ok := v.(uint64); ok {
								*dst = n
							}
						case *[]byte:
							if b, ok := v.([]byte); ok {
								*dst = b
							}
						}
					}
					return nil
				}}
			},
		}
		err = RedriveTx(t.Context(), tx, id, Handler{consumer: "audit", apply: func(context.Context, pgx.Tx, Delivery, *event.Identity) error {
			called = true
			return nil
		}})
		if !errors.Is(err, ErrConflict) || called {
			t.Fatalf("wrong consumer returned err=%v called=%t, want ErrConflict/false", err, called)
		}
	})
}
