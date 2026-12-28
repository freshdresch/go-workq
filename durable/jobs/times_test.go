package jobs

import (
	"testing"
	"time"
	_ "time/tzdata" // The machine can lack the zones.

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rule is a Times that a test writes as a function.
type rule func(after time.Time) time.Time

func (r rule) Next(after time.Time) time.Time { return r(after) }

func TestEvery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		interval    time.Duration
		after, want string
	}{
		{time.Hour, "2026-03-01T10:00:00Z", "2026-03-01T11:00:00Z"},
		{time.Hour, "2026-03-01T10:59:59.9Z", "2026-03-01T11:00:00Z"},
		{7 * 24 * time.Hour, "2026-03-01T10:00:00Z", "2026-03-05T00:00:00Z"},
		{time.Minute, "1969-12-31T23:58:30Z", "1969-12-31T23:59:00Z"},
	} {
		after, err := time.Parse(time.RFC3339, tc.after)
		require.NoError(t, err)
		assert.Equal(t, tc.want, Every(tc.interval).Next(after).Format(time.RFC3339))
	}
	assert.Panics(t, func() { Every(0) })
	assert.Panics(t, func() { Every(1500 * time.Millisecond) })
	assert.Panics(t, func() { Daily(24, 0, time.UTC) })
	assert.Panics(t, func() { Daily(0, -1, time.UTC) })
	assert.Panics(t, func() { Daily(0, 0, nil) })
}

func TestDailyAtChangesOfTheClocks(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		zone         string
		hour, minute int
		after        string
		want         []string
	}{
		"gap of an hour": {"Europe/Berlin", 2, 30, "2026-03-28T00:00:00Z", []string{
			"2026-03-28T02:30:00+01:00", "2026-03-29T03:00:00+02:00", "2026-03-30T02:30:00+02:00",
		}},
		"repeated hour": {"Europe/Berlin", 2, 30, "2026-10-24T00:00:00Z", []string{
			"2026-10-24T02:30:00+02:00", "2026-10-25T02:30:00+02:00", "2026-10-26T02:30:00+01:00",
		}},
		"gap of 30 minutes": {"Australia/Lord_Howe", 2, 15, "2026-10-02T16:00:00Z", []string{
			"2026-10-04T02:30:00+11:00", "2026-10-05T02:15:00+11:00",
		}},
		"repeated 30 minutes": {"Australia/Lord_Howe", 1, 45, "2026-04-03T16:00:00Z", []string{
			"2026-04-05T01:45:00+11:00", "2026-04-06T01:45:00+10:30",
		}},
		"gap at midnight": {"America/Havana", 0, 0, "2026-03-07T12:00:00Z", []string{
			"2026-03-08T01:00:00-04:00", "2026-03-09T00:00:00-04:00",
		}},
		"missing date": {"Pacific/Apia", 12, 0, "2011-12-29T00:00:00Z", []string{
			"2011-12-29T12:00:00-10:00", "2011-12-31T12:00:00+14:00",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			location, err := time.LoadLocation(tc.zone)
			require.NoError(t, err)
			after, err := time.Parse(time.RFC3339, tc.after)
			require.NoError(t, err)
			daily := Daily(tc.hour, tc.minute, location)
			for _, want := range tc.want {
				assert.NoError(t, checkRule(daily, after))
				after = daily.Next(after)
				assert.Equal(t, want, after.Format(time.RFC3339))
			}
		})
	}
}

func TestHaveSameNextTimes(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	hours := func(offsets ...int) Times {
		return rule(func(after time.Time) time.Time {
			for _, offset := range offsets {
				if at := now.Add(time.Duration(offset) * time.Hour); at.After(after) {
					return at
				}
			}
			return time.Time{}
		})
	}
	broken := rule(func(time.Time) time.Time { panic("broken") })
	for name, tc := range map[string]struct {
		old, added Times
		want       bool
	}{
		"equal second time":     {hours(1, 2, 3), hours(-1, 1, 2, 4), true},
		"different second time": {hours(1, 2), hours(1, 3), false},
		"different first time":  {hours(1, 3), hours(2, 3), false},
		"one second time":       {hours(1), hours(1, 2), false},
		"no times":              {hours(), hours(-1), true},
		"two errors":            {broken, broken, true},
		"an error of the old":   {broken, hours(1), false},
		"an error of the new":   {hours(1), broken, false},
	} {
		assert.Equal(t, tc.want, haveSameNextTimes(tc.old, tc.added, now), name)
	}
}

// TestAStartAheadOfTheClockDoesNotLast has the clock step back between two sets.
func TestAStartAheadOfTheClockDoesNotLast(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	hourly := Every(time.Hour)
	for name, tc := range map[string]struct{ began, want time.Time }{
		"behind": {now.Add(-time.Minute), now.Add(-time.Minute)},
		"ahead":  {now.Add(time.Hour), now},
	} {
		old := &schedule{rule: hourly, epoch: &epoch{beganAt: tc.began, rule: hourly}}
		assert.Equal(t, tc.want, epochAfterSet(old, hourly, now).beganAt, name)
	}
}
