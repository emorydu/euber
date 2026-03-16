package retry

import (
	"context"
	"log"
	"math/rand"
	"time"
)

type Config struct {
	MaxRetries  int
	InitialWait time.Duration
	MaxWait     time.Duration
	Jitter      float64
}

// DefaultConfig returns a Config with sensible default values
func DefaultConfig() Config {
	return Config{
		MaxRetries:  3,
		InitialWait: 1 * time.Second,
		MaxWait:     10 * time.Second,
		Jitter:      0.2,
	}
}

// WithBackoff executes the given operation with exponential backoff retry logic
func WithBackoff(ctx context.Context, cfg Config, operation func() error) error {
	var err error
	wait := cfg.InitialWait

	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			jitterValue := float64(wait) * cfg.Jitter
			minWait := float64(wait) - jitterValue
			maxWait := float64(wait) + jitterValue

			actualWait := time.Duration(minWait + r.Float64()*(maxWait-minWait))
			log.Printf("Retry attempt %d/%d after jittered wait %v (base %v)",
				attempt, cfg.MaxRetries, actualWait, wait)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}

			// Exponential backoff with max wait cap
			wait *= 2
			if wait > cfg.MaxWait {
				wait = cfg.MaxWait
			}
		}

		if err = operation(); err == nil {
			return nil
		}

		log.Printf("Operation failed (attempt %d/max %d): %v", attempt+1, cfg.MaxRetries, err)
	}

	return err
}
