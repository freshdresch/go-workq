package statuspage_test

import (
	"context"
	"crypto/subtle"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/statuspage"
)

// requireOperator stands for the sign-in that the application already has.
func requireOperator(password string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, given, _ := r.BasicAuth()
		if subtle.ConstantTimeCompare([]byte(given), []byte(password)) != 1 {
			w.Header().Set("WWW-Authenticate", "Basic")
			http.Error(w, "sign in", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func ExampleNewHandler() {
	parent, err := os.MkdirTemp("", "statuspage")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(parent) }()
	ctx := context.Background()
	queue, err := durable.Open(ctx, filepath.Join(parent, "queue"), durable.Config{})
	if err != nil {
		log.Fatal(err)
	}

	page, err := statuspage.NewHandler(queue, statuspage.Config{
		Prefix:       "/admin/queue",
		AllowChanges: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/admin/queue/", requireOperator("secret", page))

	for _, password := range []string{"", "secret"} {
		request := httptest.NewRequest(http.MethodGet, "/admin/queue/", nil)
		request.SetBasicAuth("operator", password)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		fmt.Println(response.Code)
	}
	fmt.Println(queue.Close(ctx))
	// Output:
	// 401
	// 200
	// <nil>
}
