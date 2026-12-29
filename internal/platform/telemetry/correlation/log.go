package correlation

import (
	"context"
	"io"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/trace"
)

type handlerOp struct {
	group string
	attrs []slog.Attr
}

type contextHandler struct {
	slog.Handler
	beforeGroup slog.Handler
	groupOps    []handlerOp
}

func NewHandler(w io.Writer) slog.Handler {
	if w == nil {
		w = io.Discard
	}
	return &contextHandler{Handler: slog.NewJSONHandler(w, nil)}
}

func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(NewHandler(w))
}

func (h *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	extra := appendContextAttrs(ctx, make([]slog.Attr, 0, 3))
	if len(extra) == 0 {
		return h.Handler.Handle(ctx, r)
	}
	if h.beforeGroup == nil {
		r = r.Clone()
		r.AddAttrs(extra...)
		return h.Handler.Handle(ctx, r)
	}
	target := h.beforeGroup.WithAttrs(extra)
	for _, op := range h.groupOps {
		if op.group != "" {
			target = target.WithGroup(op.group)
		} else {
			target = target.WithAttrs(op.attrs)
		}
	}
	return target.Handle(ctx, r)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	next := *h
	if h.beforeGroup != nil {
		next.groupOps = append(slices.Clip(h.groupOps), handlerOp{attrs: slices.Clone(attrs)})
	}
	next.Handler = h.Handler.WithAttrs(attrs)
	return &next
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	if h.beforeGroup == nil {
		next.beforeGroup = h.Handler
	}
	next.groupOps = append(slices.Clip(h.groupOps), handlerOp{group: name})
	next.Handler = h.Handler.WithGroup(name)
	return &next
}

func appendContextAttrs(ctx context.Context, attrs []slog.Attr) []slog.Attr {
	if ctx == nil {
		return attrs
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		attrs = append(attrs,
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	if ref := OperationRef(ctx); ref != "" {
		attrs = append(attrs, slog.String("op_ref", ref))
	}
	return attrs
}
