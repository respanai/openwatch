package openwatch

import (
	"context"
	"io"
	"sync"
)

type outboundCmd struct {
	seq     *uint64
	encoded []byte
}

type outboundQueue struct {
	mu     sync.Mutex
	items  []outboundCmd
	cap    int
	notify chan struct{}
}

func newOutboundQueue(capacity int) *outboundQueue {
	if capacity < 1 {
		capacity = MaxOutboundQueueSize
	}
	return &outboundQueue{
		cap:    capacity,
		notify: make(chan struct{}, 1),
	}
}

func (q *outboundQueue) isFull() bool {
	q.mu.Lock()
	full := len(q.items) >= q.cap
	q.mu.Unlock()
	return full
}

func (q *outboundQueue) push(cmd outboundCmd) bool {
	q.mu.Lock()
	if len(q.items) >= q.cap {
		q.mu.Unlock()
		return false
	}
	q.items = append(q.items, cmd)
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
	return true
}

func (q *outboundQueue) pop() (outboundCmd, bool) {
	q.mu.Lock()
	if len(q.items) == 0 {
		q.mu.Unlock()
		return outboundCmd{}, false
	}
	cmd := q.items[0]
	q.items[0] = outboundCmd{}
	q.items = q.items[1:]
	if len(q.items) == 0 {
		q.items = nil
	} else {
		select {
		case q.notify <- struct{}{}:
		default:
		}
	}
	q.mu.Unlock()
	return cmd, true
}

func (q *outboundQueue) drainAll() []outboundCmd {
	q.mu.Lock()
	items := q.items
	q.items = nil
	q.mu.Unlock()
	return items
}

type boundedQueue[T any] struct {
	mu       sync.Mutex
	items    []*T
	cap      int
	closed   bool
	termErr  error
	preserve func(*T) bool
	done     chan struct{}
	notify   chan struct{}
}

func newBoundedQueue[T any](capacity int) *boundedQueue[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &boundedQueue[T]{
		cap:    capacity,
		done:   make(chan struct{}),
		notify: make(chan struct{}, 1),
	}
}

func newEventQueue(capacity int) *boundedQueue[StreamEvent] {
	q := newBoundedQueue[StreamEvent](capacity)
	q.preserve = func(e *StreamEvent) bool { return e.Type == EventStateEnded }
	return q
}

// At capacity evict the oldest non-terminal item first.
func (q *boundedQueue[T]) push(res *T) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	if len(q.items) >= q.cap {
		i := 0
		if q.preserve != nil {
			for i < len(q.items) && q.preserve(q.items[i]) {
				i++
			}
			if i == len(q.items) {
				if !q.preserve(res) {
					q.mu.Unlock()
					return
				}
				i = 0
			}
		}
		copy(q.items[i:], q.items[i+1:])
		q.items[len(q.items)-1] = res
	} else {
		q.items = append(q.items, res)
	}
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *boundedQueue[T]) close(termErr error) {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.termErr = termErr
		close(q.done)
	}
	q.mu.Unlock()
}

func (q *boundedQueue[T]) recv(ctx context.Context) (*T, error) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			res := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			}
			if len(q.items) > 0 {
				select {
				case q.notify <- struct{}{}:
				default:
				}
			}
			q.mu.Unlock()
			return res, nil
		}
		if q.closed {
			err := q.termErr
			q.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-q.done:
		case <-q.notify:
		}
	}
}
