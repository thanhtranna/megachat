package tracing

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestHTTPAndNATSParentage(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(old)
	defer func() { _ = provider.Shutdown(context.Background()) }()
	ctx, root := Start(context.Background(), "root", trace.SpanKindInternal)
	var downstream trace.SpanContext
	srv := httptest.NewServer(HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		extracted := Extract(context.Background(), Headers(r.Context()))
		_, span := Start(extracted, "consumer", trace.SpanKindConsumer)
		downstream = span.SpanContext()
		span.End()
		w.WriteHeader(204)
	})))
	defer srv.Close()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/?token=private", nil)
	resp, err := (&http.Client{Transport: Transport{}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	root.End()
	if downstream.TraceID() != root.SpanContext().TraceID() {
		t.Fatal("trace lost")
	}
	spans := recorder.Ended()
	if len(spans) != 4 {
		t.Fatalf("%d spans", len(spans))
	}
	for _, s := range spans {
		if s.Name() == "consumer" && s.Parent().SpanID() == root.SpanContext().SpanID() {
			t.Fatal("server parent skipped")
		}
		for _, a := range s.Attributes() {
			if a.Value.AsString() == "private" {
				t.Fatal("credential exported")
			}
		}
	}
}
