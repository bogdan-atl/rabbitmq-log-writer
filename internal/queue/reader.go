package queue

import (
	"context"
	"log"
	"time"
)

type Delivery struct {
	Message string
	Ack     func() error
}

// Read lets a single consumer watch transport events while Next blocks.
// Until Ack is called, the next receive returns the same delivery, even
// across reconnects. Cancel ctx when the consumer stops.
func Read(ctx context.Context, q Queue) <-chan Delivery {
	out := make(chan Delivery)
	go func() {
		defer close(out)
		for ctx.Err() == nil {
			msg, ack, err := q.Next(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("queue next error: %v", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
					continue
				}
			}
			done := make(chan struct{})
			d := Delivery{Message: msg, Ack: func() error {
				var err error
				if ack != nil {
					err = ack()
				}
				select {
				case done <- struct{}{}:
				case <-ctx.Done():
				}
				return err
			}}
			// A synchronous handoff must finish before fetching another item.
		retry:
			for {
				select {
				case <-ctx.Done():
					return
				case <-done:
					break retry
				case out <- d:
				}
			}
		}
	}()
	return out
}
