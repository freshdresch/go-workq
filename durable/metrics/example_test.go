package metrics_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"

	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/metrics"
)

type welcomeEmail struct {
	UserID int64 `json:"user_id"`
}

func (welcomeEmail) Kind() string { return "welcome_email" }

func Example() {
	parent, err := os.MkdirTemp("", "metrics")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(parent) }()
	ctx := context.Background()

	var recorder metrics.Recorder
	queue, err := jobs.Open(ctx, filepath.Join(parent, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(slog.Default()),
		OnAttempt: recorder.Record,
	})
	if err != nil {
		log.Fatal(err)
	}
	jobs.Handle(queue, func(context.Context, jobs.Job[welcomeEmail]) error { return nil })

	recorder.AddKinds(queue.Kinds()...)

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.NewHandler(metrics.Source{
		Name: "shop", Queue: queue.Durable(), Recorder: &recorder,
	}))

	if _, err := queue.Submit(ctx, welcomeEmail{UserID: 42}); err != nil {
		log.Fatal(err)
	}
	// This makes Run return after the last job, which a service does not do.
	queue.Durable().StopAdmission()
	if err := queue.Run(ctx); err != nil {
		log.Fatal(err)
	}

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for line := range strings.Lines(response.Body.String()) {
		if strings.HasPrefix(line, "workq_attempts_total") {
			fmt.Print(line)
		}
	}
	fmt.Println(queue.Close())
	// Output:
	// workq_attempts_total{queue="shop",kind="welcome_email",outcome="acknowledged"} 1
	// workq_attempts_total{queue="shop",kind="welcome_email",outcome="retried"} 0
	// workq_attempts_total{queue="shop",kind="welcome_email",outcome="dead"} 0
	// workq_attempts_total{queue="shop",kind="welcome_email",outcome="snoozed"} 0
	// workq_attempts_total{queue="shop",kind="welcome_email",outcome="released"} 0
	// workq_attempts_total{queue="shop",kind="welcome_email",outcome="canceled"} 0
	// <nil>
}
