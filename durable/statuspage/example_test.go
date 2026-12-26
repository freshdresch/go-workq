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
	"strings"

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

// userKey is the key of the signed-in user in the context of a request.
type userKey struct{}

// signIn stands for the sign-in of the application, which knows the user. It puts the user into the
// context, where Config.OnChange finds it.
func signIn(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, _ := r.BasicAuth()
		if subtle.ConstantTimeCompare([]byte(password), []byte("secret")) != 1 {
			http.Error(w, "sign in", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, user)))
	})
}

func ExampleConfig_onChange() {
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
	id := durable.ID{Producer: durable.ProducerID("orders"), Sequence: 1}
	if _, err := queue.SubmitBatch(ctx, []durable.Entry{{ID: id}}); err != nil {
		log.Fatal(err)
	}

	page, err := statuspage.NewHandler(queue, statuspage.Config{
		AllowChanges: true,
		OnChange: func(ctx context.Context, change statuspage.Change) {
			user, _ := ctx.Value(userKey{}).(string)
			fmt.Println(user, change.Action, change.ID.Sequence, change.Decision, change.Err)
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	server := signIn(page)

	// The form of the page sends the state of the record that it showed.
	form := strings.NewReader("shown=ready+0")
	request := httptest.NewRequest(http.MethodPost, "/records/"+id.String()+"/drop", form)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.SetBasicAuth("ada", "secret")
	server.ServeHTTP(httptest.NewRecorder(), request)
	fmt.Println(queue.Close(ctx))
	// Output:
	// ada drop 1 applied <nil>
	// <nil>
}
