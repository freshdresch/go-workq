package runner

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/freshdresch/go-workq/workq"
	"github.com/freshdresch/go-workq/workq/diagnostics"
)

var (
	// ErrStopped reports rejection after admission closes, including an empty submission.
	ErrStopped = errors.New("runner: admission is stopped")
	// ErrAborted is the cause used when an explicit abort supplies no error.
	ErrAborted = errors.New("runner: aborted")
	// ErrInvalidConfig is wrapped by every error of New. An invalid setting of the queue also wraps
	// the error of workq, such as workq.ErrInvalidCapacity.
	ErrInvalidConfig = errors.New("runner: invalid config")
)

// FailureMode selects whether terminal handler failures cancel unrelated work.
type FailureMode uint8

const (
	// FailureModeAbort cancels the run on a terminal handler failure. It is the default.
	FailureModeAbort FailureMode = iota
	// FailureModeContinue processes unrelated work, while the final outcome still reports failures.
	FailureModeContinue
)

// Config specifies one runner. Shared handlers and callbacks must support concurrent calls.
type Config[T any] struct {
	// Capacity must be a power of two in [1, 2^30].
	Capacity int
	// Workers must be positive and remains fixed for the run.
	Workers int
	// Handler borrows its input until return. Nil results mean all positions succeeded.
	// Otherwise it must return one Result per position without retaining or changing input slots.
	// Result storage must remain stable until consumed. Cancellation is cooperative.
	Handler func(context.Context, []T) []Result
	// OnTerminal optionally reconciles and releases each accepted occurrence exactly once.
	// Calls can overlap. It must not join or block submitting to its own runner.
	OnTerminal func(T, ItemOutcome) error
	// FailureMode defaults to FailureModeAbort. Unknown values are invalid.
	FailureMode FailureMode
	// Retry enables bounded retries when non-nil. Its values are copied at construction.
	Retry *RetryConfig
	// ErrorLimit bounds retained operational failures by count. Zero means 16.
	ErrorLimit int
	// Queue selects batch limits, waits and diagnostics without exposing queue ownership.
	Queue QueueConfig
}

// QueueConfig contains the supported queue settings. Zero batch limits use min(32, Capacity).
type QueueConfig struct {
	// MaxPushBatch bounds each publication chunk. Nonzero values must be in [1, Capacity].
	MaxPushBatch int
	// MaxReceiveBatch bounds each acquired batch. Nonzero values must be in [1, Capacity].
	MaxReceiveBatch int
	// ProducerWait is copied when supplied. Nil uses the workq default, unlike an explicit zero.
	ProducerWait *workq.WaitStrategy
	// ConsumerWait is copied when supplied. Nil uses the workq default, unlike an explicit zero.
	ConsumerWait *workq.WaitStrategy
	// Diagnostics uses workq's validation and defaults, including disabled diagnostics at zero.
	Diagnostics diagnostics.Config
}

// RetryConfig bounds handler attempts without publishing retry work back to the queue.
type RetryConfig struct {
	// MaxAttempts must be positive and includes the original handler invocation.
	MaxAttempts int
	// Delay is called once for each failed item that has attempts left. Returning false declines
	// the retry. It must return promptly, support concurrency, and return a nonnegative duration even
	// when declining retry. It must not wait for terminal callbacks or runner completion.
	Delay func(FailedAttempt) (time.Duration, bool)
}

// FailedAttempt describes the failure that RetryConfig.Delay decides on.
type FailedAttempt struct {
	// Attempt starts at 1.
	Attempt     int
	MaxAttempts int
	Err         error
}

func resolveConfig[T any](config Config[T]) (Config[T], error) {
	if config.Workers <= 0 {
		return Config[T]{}, fmt.Errorf("workers must be positive: %d", config.Workers)
	}
	if config.Handler == nil {
		return Config[T]{}, errors.New("handler is nil")
	}
	if config.FailureMode != FailureModeAbort && config.FailureMode != FailureModeContinue {
		return Config[T]{}, fmt.Errorf("invalid failure mode: %d", config.FailureMode)
	}
	if config.ErrorLimit < 0 {
		return Config[T]{}, fmt.Errorf("negative error limit: %d", config.ErrorLimit)
	}
	if config.ErrorLimit == 0 {
		config.ErrorLimit = 16
	}
	if config.Retry != nil {
		policy := *config.Retry
		if policy.MaxAttempts <= 0 {
			return Config[T]{}, errors.New("retry max attempts must be positive")
		}
		if policy.Delay == nil {
			return Config[T]{}, errors.New("retry delay is nil")
		}
		config.Retry = &policy
	}
	if config.Queue.ProducerWait != nil {
		strategy := *config.Queue.ProducerWait
		config.Queue.ProducerWait = &strategy
	}
	if config.Queue.ConsumerWait != nil {
		strategy := *config.Queue.ConsumerWait
		config.Queue.ConsumerWait = &strategy
	}
	return config, nil
}

func queueOptions[T any](config Config[T]) []workq.Option {
	options := []workq.Option{workq.WithDiagnostics(config.Queue.Diagnostics)}
	if config.Workers == 1 {
		options = append(options, workq.WithSingleConsumer())
	}
	if config.Queue.MaxPushBatch != 0 {
		options = append(options, workq.WithMaxPushBatch(config.Queue.MaxPushBatch))
	}
	if config.Queue.MaxReceiveBatch != 0 {
		options = append(options, workq.WithMaxReceiveBatch(config.Queue.MaxReceiveBatch))
	}
	if config.Queue.ProducerWait != nil {
		options = append(options, workq.WithProducerWait(*config.Queue.ProducerWait))
	}
	if config.Queue.ConsumerWait != nil {
		options = append(options, workq.WithConsumerWait(*config.Queue.ConsumerWait))
	}
	return options
}
