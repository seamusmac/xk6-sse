package sse

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/grafana/sobek"
	"go.k6.io/k6/v2/js/modules"
	"go.k6.io/k6/v2/lib"
	"go.k6.io/k6/v2/metrics"
)

// Ready states of an async client, the same values as the browser EventSource API.
const (
	StateConnecting = 0
	StateOpen       = 1
	StateClosed     = 2
)

// asyncEvents are the event names accepted by AsyncClient.on().
var asyncEvents = map[string]bool{"open": true, "event": true, "error": true, "close": true} //nolint:gochecknoglobals

// AsyncClient is an SSE connection that does not block the event loop, returned by sse.openAsync().
//
// The connection runs in a background goroutine, and everything that touches the JS
// runtime (handlers, promises, readyState) is queued back onto the event loop through tq.
// Fields marked "event loop only" must not be read or written from any other goroutine.
type AsyncClient struct {
	vu      modules.VU
	rt      *sobek.Runtime
	url     string
	metrics *sseMetrics
	tq      *taskQueue

	// cancel aborts the connection, whether it is still connecting or streaming.
	cancel context.CancelFunc
	// closing is set once close() was called, so the reader treats the resulting
	// read error as a normal end of stream rather than an error.
	closing atomic.Bool

	readyState    int                         // event loop only
	closeFired    bool                        // event loop only
	handlers      map[string][]sobek.Callable // event loop only
	waiters       []*eventWaiter              // event loop only
	resolveClosed func(any) error             // event loop only
}

// eventWaiter is a pending AsyncClient.waitFor() promise.
type eventWaiter struct {
	predicate sobek.Callable
	resolve   func(any) error
	reject    func(any) error
	timer     *time.Timer
}

// OpenAsync implements sse.openAsync(url, [params]). It returns the client immediately and
// connects in the background, so the script keeps running and several connections can be
// open at the same time. Register handlers with client.on() before the script next yields
// to the event loop (any await, or the end of the iteration function) to see every event.
//
// The iteration does not end while the connection is open: call client.close(), or set a
// timeout in params.
func (mi *sse) OpenAsync(url string, args ...sobek.Value) (*sobek.Object, error) {
	state := mi.vu.State()
	if state == nil {
		return nil, ErrSSEInInitContext
	}
	rt := mi.vu.Runtime()

	parsedArgs, err := parseOpenAsyncArgs(state, rt, args...)
	if err != nil {
		return nil, err
	}
	parsedArgs.tagsAndMeta.SetSystemTagOrMetaIfEnabled(state.Options.SystemTags, metrics.TagURL, url)

	ctx := mi.vu.Context()
	reqCtx, cancel := context.WithCancel(ctx)
	closedPromise, resolveClosed, _ := rt.NewPromise()

	c := &AsyncClient{
		vu:            mi.vu,
		rt:            rt,
		url:           url,
		metrics:       mi.metrics,
		tq:            newTaskQueue(mi.vu.RegisterCallback),
		cancel:        cancel,
		readyState:    StateConnecting,
		handlers:      make(map[string][]sobek.Callable),
		resolveClosed: resolveClosed,
	}

	obj, err := c.newJSObject(closedPromise)
	if err != nil {
		cancel()
		c.tq.Close()
		return nil, err
	}

	go c.run(ctx, reqCtx, state, parsedArgs, mi)

	return obj, nil
}

func (c *AsyncClient) newJSObject(closedPromise *sobek.Promise) (*sobek.Object, error) {
	obj := c.rt.NewObject()
	for name, value := range map[string]any{
		"url":     c.url,
		"on":      c.on,
		"close":   c.close,
		"waitFor": c.waitFor,
		"closed":  closedPromise,
	} {
		if err := obj.Set(name, value); err != nil {
			return nil, err
		}
	}
	readyState := c.rt.ToValue(func() int { return c.readyState })
	if err := obj.DefineAccessorProperty("readyState", readyState, nil, sobek.FLAG_FALSE, sobek.FLAG_TRUE); err != nil {
		return nil, err
	}
	return obj, nil
}

// run connects and reads the stream. It runs in its own goroutine and never touches the
// JS runtime directly.
func (c *AsyncClient) run(ctx, reqCtx context.Context, state *lib.State, args *sseOpenArgs, mi *sse) {
	client, connEndHook, err := mi.open(ctx, reqCtx, state, c.rt, c.url, args)

	var response *HTTPResponse
	defer func() {
		if client.resp != nil {
			_ = client.resp.Body.Close()
		}
		client.httpClient.CloseIdleConnections()
		if connEndHook != nil {
			connEndHook()
		}
		c.tq.Queue(func() error { return c.onClosed(response) })
		c.tq.Close()
	}()

	if err != nil {
		response = client.wrapHTTPResponse(err.Error())
		c.queueError(err)
		return
	}
	response = client.wrapHTTPResponse("")
	openResponse := *response
	c.tq.Queue(func() error { return c.onOpen(&openResponse) })

	err = readEventStream(client.resp.Body, func(event Event) {
		metrics.PushIfNotDone(ctx, state.Samples, metrics.Sample{
			TimeSeries: metrics.TimeSeries{
				Metric: c.metrics.SSEEventReceived,
				Tags:   args.tagsAndMeta.Tags,
			},
			Time:     time.Now(),
			Metadata: args.tagsAndMeta.Metadata,
			Value:    1,
		})
		c.tq.Queue(func() error { return c.onEvent(event) })
	}, c.queueError)

	if err != nil && !errors.Is(err, io.EOF) && !c.closing.Load() {
		response.Error = err.Error()
		c.queueError(err)
	}
}

// queueError dispatches an 'error' event, unless the error is the result of close().
// Safe to call from any goroutine.
func (c *AsyncClient) queueError(err error) {
	if c.closing.Load() {
		return
	}
	c.tq.Queue(func() error {
		if c.closing.Load() {
			return nil
		}
		if len(c.handlers["error"]) == 0 {
			if state := c.vu.State(); state != nil && state.Logger != nil {
				state.Logger.WithError(err).WithField("url", c.url).
					Warn("sse: unhandled error, register client.on('error', ...) to handle it")
			}
			return nil
		}
		return c.dispatch("error", c.rt.ToValue(err))
	})
}

func (c *AsyncClient) onOpen(response *HTTPResponse) error {
	if c.readyState != StateConnecting {
		return nil
	}
	c.readyState = StateOpen
	return c.dispatch("open", c.rt.ToValue(response))
}

func (c *AsyncClient) onEvent(event Event) error {
	if c.readyState != StateOpen {
		return nil // close() was called, drop what was already read
	}
	value := c.rt.ToValue(event)
	if err := c.dispatch("event", value); err != nil {
		return err
	}
	return c.notifyWaiters(value)
}

func (c *AsyncClient) onClosed(response *HTTPResponse) error {
	if c.closeFired {
		return nil
	}
	c.closeFired = true
	c.readyState = StateClosed

	waiters := c.waiters
	c.waiters = nil
	for _, w := range waiters {
		w.stop()
		closedErr := errors.New("sse: connection closed before a matching event was received")
		if err := w.reject(c.rt.NewGoError(closedErr)); err != nil {
			return err
		}
	}

	// 'close' handlers first, then the closed promise, whose reactions run as soon as
	// it resolves.
	value := c.rt.ToValue(response)
	dispatchErr := c.dispatch("close", value)
	if err := c.resolveClosed(value); err != nil {
		return err
	}
	return dispatchErr
}

// dispatch calls every handler for event. A handler that throws aborts the iteration, the
// same as an exception in the iteration function, so the connection is closed too.
func (c *AsyncClient) dispatch(event string, args ...sobek.Value) error {
	for _, handler := range c.handlers[event] {
		if _, err := handler(sobek.Undefined(), args...); err != nil {
			c.close()
			return err
		}
	}
	return nil
}

// on implements client.on(event, handler).
func (c *AsyncClient) on(event string, handler sobek.Value) error {
	if !asyncEvents[event] {
		return fmt.Errorf("sse: unknown event %q, expected one of open, event, error, close", event)
	}
	fn, ok := sobek.AssertFunction(handler)
	if !ok {
		return fmt.Errorf("sse: the %q handler must be a function", event)
	}
	c.handlers[event] = append(c.handlers[event], fn)
	return nil
}

// close implements client.close(). It may be called at any time, including while still
// connecting, and more than once. Events already read but not yet dispatched are dropped;
// the 'close' event and the closed promise follow once the connection is torn down.
func (c *AsyncClient) close() {
	if c.readyState == StateClosed {
		return
	}
	c.readyState = StateClosed
	c.closing.Store(true)
	c.cancel()
}

// waitFor implements client.waitFor([predicate], [timeout]): a promise of the next event for
// which predicate(event) is truthy (any event when omitted). It rejects when timeout (a
// number of milliseconds, or a duration string such as "5s") elapses first, when the
// connection closes first, or when predicate throws.
func (c *AsyncClient) waitFor(predicate, timeout sobek.Value) (*sobek.Promise, error) {
	w := &eventWaiter{}
	if !isNullish(predicate) {
		fn, ok := sobek.AssertFunction(predicate)
		if !ok {
			return nil, errors.New("sse: waitFor() predicate must be a function")
		}
		w.predicate = fn
	}
	d, err := parseWaitTimeout(timeout)
	if err != nil {
		return nil, err
	}

	promise, resolve, reject := c.rt.NewPromise()
	w.resolve, w.reject = resolve, reject

	if c.closeFired {
		err := reject(c.rt.NewGoError(errors.New("sse: connection already closed")))
		return promise, err
	}

	if d > 0 {
		w.timer = time.AfterFunc(d, func() {
			c.tq.Queue(func() error {
				if !c.removeWaiter(w) {
					return nil // already settled
				}
				return w.reject(c.rt.NewGoError(fmt.Errorf("sse: no matching event received within %s", d)))
			})
		})
	}
	c.waiters = append(c.waiters, w)
	return promise, nil
}

func (c *AsyncClient) notifyWaiters(event sobek.Value) error {
	for _, w := range append([]*eventWaiter(nil), c.waiters...) {
		matched := true
		if w.predicate != nil {
			result, err := w.predicate(sobek.Undefined(), event)
			if err != nil {
				c.removeWaiter(w)
				w.stop()
				if rejErr := w.reject(errValue(err)); rejErr != nil {
					return rejErr
				}
				continue
			}
			matched = result.ToBoolean()
		}
		if matched {
			c.removeWaiter(w)
			w.stop()
			if err := w.resolve(event); err != nil {
				return err
			}
		}
	}
	return nil
}

// stop cancels the waiter's timeout, if any.
func (w *eventWaiter) stop() {
	if w.timer != nil {
		w.timer.Stop()
	}
}

func (c *AsyncClient) removeWaiter(w *eventWaiter) bool {
	for i, other := range c.waiters {
		if other == w {
			c.waiters = append(c.waiters[:i], c.waiters[i+1:]...)
			return true
		}
	}
	return false
}

// errValue unwraps a JS exception so a rejected promise carries the original thrown value.
func errValue(err error) any {
	var exception *sobek.Exception
	if errors.As(err, &exception) {
		return exception.Value()
	}
	return err
}

func isNullish(v sobek.Value) bool {
	return v == nil || sobek.IsUndefined(v) || sobek.IsNull(v)
}

func parseWaitTimeout(v sobek.Value) (time.Duration, error) {
	if isNullish(v) {
		return 0, nil
	}
	switch exported := v.Export().(type) {
	case int64:
		return time.Duration(exported) * time.Millisecond, nil
	case float64:
		return time.Duration(exported * float64(time.Millisecond)), nil
	case string:
		d, err := time.ParseDuration(exported)
		if err != nil {
			return 0, fmt.Errorf("sse: invalid waitFor() timeout: %w", err)
		}
		return d, nil
	default:
		return 0, fmt.Errorf("sse: invalid waitFor() timeout %v, expected milliseconds or a duration string", exported)
	}
}

func parseOpenAsyncArgs(state *lib.State, rt *sobek.Runtime, args ...sobek.Value) (*sseOpenArgs, error) {
	parsedArgs := newConnectArgs(state)
	switch len(args) {
	case 0:
		return parsedArgs, nil
	case 1:
	default:
		return nil, errors.New("invalid number of arguments to sse.openAsync, expected (url, [params])")
	}

	paramsV := args[0]
	if _, isFunc := sobek.AssertFunction(paramsV); isFunc {
		return nil, errors.New(
			"sse.openAsync takes no setup function, register handlers with client.on() on the returned client")
	}
	if isNullish(paramsV) {
		return parsedArgs, nil
	}
	if err := parseConnectOptionalArgs(paramsV, rt, parsedArgs); err != nil {
		return nil, err
	}
	return parsedArgs, nil
}

// readEventStream parses a text/event-stream body until it ends, calling onEvent for every
// event and onInvalid for every line it can't parse. Events are dispatched on every blank
// line, the same as sse.open(), and both LF and CRLF line endings are supported. It returns
// the error that ended the stream, io.EOF when the server closed it.
func readEventStream(body io.Reader, onEvent func(Event), onInvalid func(error)) error {
	reader := bufio.NewReader(body)
	event := Event{}
	var data bytes.Buffer

	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return err // a trailing line without a newline is an incomplete event, dropped
		}
		value := bytes.TrimRight(line, "\r\n")

		if len(value) == 0 {
			event.Data = strings.TrimSuffix(data.String(), "\n")
			onEvent(event)
			event = Event{}
			data.Reset()
			continue
		}

		field, fieldValue, _ := bytes.Cut(value, []byte(":"))
		fieldValue = bytes.TrimPrefix(fieldValue, []byte(" "))
		switch string(field) {
		case "": // comment
			event.Comment = string(fieldValue)
		case "id":
			event.ID = string(fieldValue)
		case "event":
			event.Name = string(fieldValue)
		case "data":
			data.Write(fieldValue)
			data.WriteByte('\n')
		case "retry":
			// reconnection is not supported, ignore
		default:
			onInvalid(errors.New("unknown event: " + string(line)))
		}
	}
}
