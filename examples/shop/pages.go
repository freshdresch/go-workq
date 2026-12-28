package main

import (
	"bytes"
	"crypto/subtle"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"net/http"

	"github.com/freshdresch/go-workq/durable/metrics"
	"github.com/freshdresch/go-workq/durable/statuspage"
)

const (
	statusPrefix = "/queue"
	operator     = "operator"
)

func newHandler(shop *teaShop, password string) (http.Handler, error) {
	page, err := statuspage.NewHandler(shop.queue.Durable(), statuspage.Config{
		Prefix: statusPrefix, AllowChanges: true, FormatPayload: statuspage.JSON,
		OnChange: shop.handleChange,
	})
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.Handle("GET /{$}", handleShop(shop))
	mux.Handle("POST /orders", handleOrder(shop))
	mux.Handle(statusPrefix+"/", requireOperator(password, page))
	mux.Handle("GET /metrics", requireOperator(password, metrics.NewHandler(metrics.Source{
		Name: "shop", Queue: shop.queue.Durable(), Recorder: &shop.attempts,
	})))
	return http.NewCrossOriginProtection().Handler(mux), nil
}

// requireOperator is a simple sign-in. Use the one of your application in its place. It needs TLS
// if the address is not local.
func requireOperator(password string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, given, _ := r.BasicAuth()
		if subtle.ConstantTimeCompare([]byte(user), []byte(operator))&
			subtle.ConstantTimeCompare([]byte(given), []byte(password)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="queue"`)
			http.Error(w, "sign in", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// prices are in cents. Another item costs 0, which order.valid refuses.
var prices = map[string]int64{"tea": 450, "mug": 1200, "teapot": 3900}

//go:embed page.html again.html
var pageFiles embed.FS

var pages = template.Must(template.New("").Funcs(template.FuncMap{
	"money": func(cents int64) string { return fmt.Sprintf("€%d.%02d", cents/100, cents%100) },
}).ParseFS(pageFiles, "*.html"))

func (s *teaShop) showPage(
	w http.ResponseWriter, r *http.Request, status int, name string, data map[string]any,
) {
	var page bytes.Buffer
	if err := pages.ExecuteTemplate(&page, name, data); err != nil {
		s.showProblem(w, r, err)
		return
	}
	w.WriteHeader(status)
	_, _ = page.WriteTo(w) // An error means that the client has gone.
}

func (s *teaShop) showProblem(w http.ResponseWriter, r *http.Request, err error) {
	s.logger.ErrorContext(r.Context(), "page not shown", "err", err)
	http.Error(w, "The shop has a problem. Try again later.", http.StatusInternalServerError)
}

func handleShop(shop *teaShop) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orders, err := shop.latestOrders(r.Context())
		if err != nil {
			shop.showProblem(w, r, err)
			return
		}
		shop.showPage(w, r, http.StatusOK, "page.html", map[string]any{
			// The number belongs to the form, so that sending it twice places one order.
			"Number": newOrderNumber(), "Prices": prices, "GoodCard": goodCard, "RefusedCard": refusedCard,
			"Live": r.URL.Query().Has("live"), "StatusPage": statusPrefix,
			"Payments": shop.payments.snapshot(), "Allowed": allowedPerSecond, "Starts": startsPerSecond,
			"Burst": startBurst, "MaxRunning": maxRunning,
			"Report": shop.report.Load(), "Orders": orders,
		})
	})
}

func handleOrder(shop *teaShop) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		if err := r.ParseForm(); err != nil {
			status := http.StatusBadRequest
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			http.Error(w, "The shop cannot read this form.", status)
			return
		}

		placed := order{
			Number: r.PostForm.Get("number"), Customer: r.PostForm.Get("customer"),
			Card: r.PostForm.Get("card"), Cents: prices[r.PostForm.Get("item")],
		}
		if !placed.valid() {
			http.Error(
				w, "The order needs a name of at most 40 characters, a card, and an item. "+
					"Open the shop again for a new form.", http.StatusBadRequest,
			)
			return
		}

		err := shop.place(r.Context(), placed)
		switch {
		case err == nil:
			http.Redirect(w, r, "/", http.StatusSeeOther)
		case errors.Is(err, errOtherOrder):
			http.Error(
				w, "This form has already placed another order. Open the shop again to place a new one.",
				http.StatusConflict,
			)
		default:
			// The order may be stored, such as if only the answer to the commit was lost.
			shop.logger.ErrorContext(r.Context(), "order failed", "order", placed.Number, "err", err)
			shop.showPage(w, r, http.StatusServiceUnavailable, "again.html", map[string]any{
				"Order": placed, "Item": r.PostForm.Get("item"),
			})
		}
	})
}
