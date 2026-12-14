package telegram

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"
)

const (
	pollSeconds   = 25
	pollInterval  = time.Second
	updateLimit   = 100
	parallelUsers = 8
)

type pendingUpdate struct {
	update Update
	done   bool
}

type pollResult struct {
	updates []Update
	err     error
}

// pollQueue принадлежит циклу опроса.
type pollQueue struct {
	pending   []*pendingUpdate
	known     map[int64]struct{}
	active    map[int64]struct{}
	completed chan *pendingUpdate
	workers   sync.WaitGroup
}

// Run читает обновления и ждёт обработчики при отмене.
func (b *Bot) Run(ctx context.Context) {
	queue := pollQueue{
		known:     make(map[int64]struct{}),
		active:    make(map[int64]struct{}),
		completed: make(chan *pendingUpdate, parallelUsers),
	}
	defer queue.workers.Wait()

	var offset int64
	for ctx.Err() == nil {
		offset = queue.advance(offset)
		queue.dispatch(ctx, b)
		updates, err := queue.poll(ctx, b, offset)
		if err != nil {
			if b.opts.Logger != nil && ctx.Err() == nil {
				b.opts.Logger.WarnContext(ctx, "Telegram polling failed",
					"offset", offset, "pending", len(queue.pending), "error_code", "transport_failed")
			}
			queue.waitForRetry(ctx, b, retryDelay(err))
			continue
		}
		queue.observe(updates, offset)
		queue.dispatch(ctx, b)
		if len(queue.pending) > 0 {
			queue.wait(ctx)
		}
	}
}

func (q *pollQueue) poll(ctx context.Context, bot *Bot, offset int64) ([]Update, error) {
	pending := len(q.pending)
	if pending == 0 {
		return bot.poll(ctx, offset, pending)
	}

	result := make(chan pollResult, 1)
	q.workers.Go(func() {
		updates, err := bot.poll(ctx, offset, pending)
		result <- pollResult{updates: updates, err: err}
	})
	for {
		select {
		case item := <-q.completed:
			q.complete(item)
			q.dispatch(ctx, bot)
		case reply := <-result:
			return reply.updates, reply.err
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for Telegram getUpdates: %w", ctx.Err())
		}
	}
}

func (b *Bot) poll(ctx context.Context, offset int64, pending int) ([]Update, error) {
	timeout := pollSeconds
	if pending > 0 {
		timeout = 0
	}
	values := url.Values{
		"offset":          {strconv.FormatInt(offset, 10)},
		"timeout":         {strconv.Itoa(timeout)},
		"limit":           {strconv.Itoa(updateLimit)},
		"allowed_updates": {`["message"]`},
	}
	var updates []Update
	err := b.form(ctx, "getUpdates", values, &updates)
	return updates, err
}

func (q *pollQueue) observe(updates []Update, offset int64) {
	for _, update := range updates {
		if len(q.pending) == updateLimit {
			break
		}
		if _, seen := q.known[update.ID]; seen || update.ID < offset {
			continue
		}
		q.known[update.ID] = struct{}{}
		q.pending = append(q.pending, &pendingUpdate{update: update, done: update.Message == nil})
	}
}

func (q *pollQueue) dispatch(ctx context.Context, bot *Bot) {
	for _, item := range q.pending {
		if len(q.active) == parallelUsers || ctx.Err() != nil {
			return
		}
		if item.done {
			continue
		}
		sender := item.update.Message.From.ID
		if _, busy := q.active[sender]; busy {
			continue
		}
		q.active[sender] = struct{}{}
		q.workers.Go(func() {
			bot.processUpdate(ctx, item.update)
			q.completed <- item
		})
	}
}

func (b *Bot) processUpdate(ctx context.Context, update Update) {
	err := b.handleUpdate(ctx, update, true)
	if b.opts.Logger == nil || ctx.Err() != nil {
		return
	}
	if err != nil {
		b.opts.Logger.WarnContext(
			ctx,
			"Telegram update failed",
			"event_id",
			update.ID,
			"error_code",
			"transport_failed",
		)
		return
	}
	b.opts.Logger.DebugContext(ctx, "Telegram update completed", "event_id", update.ID)
}

func (q *pollQueue) wait(ctx context.Context) {
	timer := time.NewTimer(pollInterval)
	defer timer.Stop()
	select {
	case item := <-q.completed:
		q.complete(item)
	case <-timer.C:
	case <-ctx.Done():
	}
}

func (q *pollQueue) waitForRetry(ctx context.Context, bot *Bot, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case item := <-q.completed:
			q.complete(item)
			q.dispatch(ctx, bot)
		case <-timer.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (q *pollQueue) complete(item *pendingUpdate) {
	item.done = true
	delete(q.active, item.update.Message.From.ID)
}

// Telegram подтверждает все обновления до offset, поэтому продвигаем его только через завершённый
// префикс в порядке получения.
func (q *pollQueue) advance(offset int64) int64 {
	count := 0
	for _, item := range q.pending {
		if !item.done {
			break
		}
		offset = max(offset, item.update.ID+1)
		delete(q.known, item.update.ID)
		count++
	}
	q.pending = slices.Delete(q.pending, 0, count)
	return offset
}
