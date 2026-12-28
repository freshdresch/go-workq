package metrics

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
)

const contentType = "text/plain; version=0.0.4; charset=utf-8"

// NewHandler returns a handler that answers each request with the present values of the sources, in
// the text format of Prometheus. It panics like [Collect].
//
// If the program can close its queue and open it again, call NewHandler for each request, with the
// present queue or nil. The call is cheap.
//
// The page has no sign-in. It shows the names of kinds and limits.
func NewHandler(sources ...Source) http.Handler {
	checkSources(sources)
	sources = slices.Clone(sources)
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		page := appendText(nil, collect(sources))
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(page) // An error means that the scraper has gone.
	})
}

func appendText(page []byte, families []Family) []byte {
	for _, family := range families {
		page = append(page, "# HELP "+family.Name+" "+family.Help+"\n"...)
		page = append(page, "# TYPE "+family.Name+" "+family.Type.String()+"\n"...)
		for _, sample := range family.Samples {
			page = appendSample(page, family, sample)
		}
	}
	return page
}

func appendSample(page []byte, family Family, sample Sample) []byte {
	if family.Type == TypeGauge || family.Type == TypeCounter {
		return appendLine(page, family.Name, formatFloat(sample.Value), sample.Labels)
	}
	count := strconv.FormatUint(sample.Count, 10)
	if family.Type == TypeHistogram {
		for _, bucket := range sample.Buckets {
			page = appendLine(
				page, family.Name+"_bucket", strconv.FormatUint(bucket.Count, 10),
				sample.Labels, Label{"le", formatFloat(bucket.UpperBound)},
			)
		}
		page = appendLine(page, family.Name+"_bucket", count, sample.Labels, Label{"le", "+Inf"})
	}
	page = appendLine(page, family.Name+"_sum", formatFloat(sample.Sum), sample.Labels)
	return appendLine(page, family.Name+"_count", count, sample.Labels)
}

var labelEscapes = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// appendLine requires at least one label.
func appendLine(page []byte, name, value string, labels []Label, more ...Label) []byte {
	page = append(page, name...)
	separator := byte('{')
	for _, group := range [][]Label{labels, more} {
		for _, label := range group {
			page = append(page, separator)
			page = append(page, label.Name+`="`+labelEscapes.Replace(label.Value)+`"`...)
			separator = ','
		}
	}
	return append(page, "} "+value+"\n"...)
}

func formatFloat(value float64) string { return strconv.FormatFloat(value, 'g', -1, 64) }
