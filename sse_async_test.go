package sse

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.k6.io/k6/v2/metrics"
)

// newAsyncTestState adds long-lived streams to the shared test server:
// /sse-stream sends "tick-N" every 5ms until the client goes away,
// /sse-hang sends headers and then nothing.
func newAsyncTestState(t *testing.T) (testState, func(string) string) {
	t.Helper()
	test, sr, _ := newAsyncTestStateWithLogs(t)
	return test, sr
}

func newAsyncTestStateWithLogs(t *testing.T) (testState, func(string) string, *logtest.Hook) {
	t.Helper()
	test := newTestState(t)
	test.tb.Mux.Handle("/sse-stream", sseStreamHandler())
	test.tb.Mux.Handle("/sse-hang", sseHangHandler())
	logger, hook := logtest.NewNullLogger()
	test.VU.StateField.Logger = logger
	return test, test.tb.Replacer.Replace, hook
}

func TestOpenAsync(t *testing.T) {
	t.Parallel()

	t.Run("nominal get", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var log = [];
		var client = sse.openAsync("HTTPBIN_IP_URL/sse");
		log.push("returned:" + client.readyState);
		client.on("open", function(res) { log.push("open:" + res.status + ":" + client.readyState); });
		client.on("event", function(event) { log.push("event:" + event.id + ":" + event.name + ":" + event.data); });
		client.on("error", function(err) { throw new Error("unexpected error " + err); });
		client.on("close", function(res) { log.push("close:" + res.status); });
		client.closed.then(function(res) {
			log.push("closed:" + res.status + ":" + client.readyState);
			var expected = [
				"returned:0",
				"open:200:1",
				'event:ABCD::{"ping": "pong"}\n{"hello": "sse"}',
				'event::EFGH:{"hello": "sse"}',
				"close:200",
				"closed:200:2",
			];
			if (JSON.stringify(log) !== JSON.stringify(expected)) {
				throw new Error("unexpected log: " + JSON.stringify(log));
			}
		});
		`))
		require.NoError(t, err)

		samples := metrics.GetBufferedSamples(test.samples)
		assertSseCount(t, samples, sr("HTTPBIN_IP_URL/sse"), 2)
		assertSSEMetricsEmitted(t, samples, "", sr("HTTPBIN_IP_URL/sse"), http.StatusOK, "")
	})

	t.Run("does not block the script", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var log = [];
		function listen(name) {
			var count = 0;
			var client = sse.openAsync("HTTPBIN_IP_URL/sse-stream", {tags: {name: name}});
			client.on("event", function(event) {
				log.push(name);
				if (++count === 5) client.close();
			});
			return client;
		}
		var a = listen("a");
		var b = listen("b");
		log.push("sync code after both opens");
		Promise.all([a.closed, b.closed]).then(function() {
			if (log[0] !== "sync code after both opens") {
				throw new Error("script was blocked: " + JSON.stringify(log));
			}
			var as = log.filter(function(x) { return x === "a"; }).length;
			var bs = log.filter(function(x) { return x === "b"; }).length;
			if (as !== 5 || bs !== 5) {
				throw new Error("unexpected events: " + JSON.stringify(log));
			}
		});
		`))
		require.NoError(t, err)
	})

	t.Run("post method", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse", {
			method: "POST",
			body: '{"ping": true}',
			headers: {"content-type": "application/json", "Authorization": "Bearer XXXX"},
		});
		client.waitFor().then(function(event) {
			if (event.id !== "pong" || event.data !== '{"ping": "pong"}') {
				throw new Error("unexpected event: " + JSON.stringify(event));
			}
		});
		`))
		require.NoError(t, err)
	})

	t.Run("open with null params", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`sse.openAsync("HTTPBIN_IP_URL/sse", null);`))
		require.NoError(t, err)
	})
}

func TestOpenAsyncClose(t *testing.T) {
	t.Parallel()

	t.Run("close from an event handler", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var events = 0, closes = 0;
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-stream");
		client.on("event", function() {
			events++;
			if (events === 3) {
				client.close();
				client.close(); // idempotent
			}
		});
		client.on("error", function(err) { throw new Error("close must not raise an error: " + err); });
		client.on("close", function() { closes++; });
		client.closed.then(function(res) {
			if (events !== 3) throw new Error("events after close: " + events);
			if (closes !== 1) throw new Error("close fired " + closes + " times");
			if (res.status !== 200) throw new Error("unexpected status " + res.status);
		});
		`))
		require.NoError(t, err)

		samples := metrics.GetBufferedSamples(test.samples)
		assertMetricEmittedCount(t, metrics.HTTPReqsName, samples, sr("HTTPBIN_IP_URL/sse-stream"), 1)
	})

	t.Run("close while connecting", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var opened = false;
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-hang");
		client.on("open", function() { opened = true; });
		client.close();
		if (client.readyState !== 2) throw new Error("readyState " + client.readyState);
		client.closed.then(function() {
			if (opened) throw new Error("open fired after close");
		});
		`))
		require.NoError(t, err)
	})

	t.Run("iteration end closes the connection", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		done := make(chan error, 1)
		go func() {
			_, err := test.RunOnEventLoop(sr(`
			var client = sse.openAsync("HTTPBIN_IP_URL/sse-hang");
			throw new Error("iteration failed");
			`))
			done <- err
		}()
		time.Sleep(50 * time.Millisecond)
		test.CancelContext() // what k6 does at the end of every iteration

		select {
		case err := <-done:
			require.ErrorContains(t, err, "iteration failed")
		case <-time.After(5 * time.Second):
			t.Fatal("the connection kept the event loop alive after the iteration ended")
		}
	})
}

func TestOpenAsyncWaitFor(t *testing.T) {
	t.Parallel()

	t.Run("predicate", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-stream");
		(async function() {
			try {
				var event = await client.waitFor(function(e) { return e.data === "tick-3"; }, "2s");
				if (event.id !== "3") throw new Error("unexpected event " + JSON.stringify(event));
				var next = await client.waitFor(null, 2000);
				if (next.data !== "tick-4") throw new Error("unexpected next event " + JSON.stringify(next));
			} finally {
				client.close();
			}
		})();
		`))
		require.NoError(t, err)
	})

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-hang");
		client.waitFor(null, 50).then(
			function() { throw new Error("should have timed out"); },
			function(err) {
				if (String(err).indexOf("no matching event received within 50ms") < 0) {
					throw new Error("unexpected rejection: " + err);
				}
				client.close();
			});
		`))
		require.NoError(t, err)
	})

	t.Run("rejects when the stream ends first", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse");
		client.waitFor(function(e) { return e.data === "never"; }).then(
			function() { throw new Error("should have been rejected"); },
			function(err) {
				if (String(err).indexOf("connection closed before a matching event") < 0) {
					throw new Error("unexpected rejection: " + err);
				}
				return client.waitFor().then(
					function() { throw new Error("waitFor after close should reject"); },
					function(err) {
						if (String(err).indexOf("already closed") < 0) throw new Error("unexpected rejection: " + err);
					});
			});
		`))
		require.NoError(t, err)
	})

	t.Run("predicate that throws rejects", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-stream");
		client.waitFor(function() { throw new Error("boom"); }).then(
			function() { throw new Error("should have been rejected"); },
			function(err) {
				if (err.message !== "boom") throw new Error("unexpected rejection: " + err);
				client.close();
			});
		`))
		require.NoError(t, err)
	})

	t.Run("invalid arguments", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse");
		var failures = 0;
		try { client.waitFor("not a function"); } catch (e) { failures++; }
		try { client.waitFor(null, "soon"); } catch (e) { failures++; }
		try { client.waitFor(null, {}); } catch (e) { failures++; }
		if (failures !== 3) throw new Error("expected 3 failures, got " + failures);
		`))
		require.NoError(t, err)
	})
}

func TestOpenAsyncErrors(t *testing.T) {
	t.Parallel()

	t.Run("connection error", func(t *testing.T) {
		t.Parallel()
		test, _ := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(`
		var errors = [], opened = false;
		var client = sse.openAsync("INVALID");
		client.on("open", function() { opened = true; });
		client.on("error", function(err) { errors.push(err.error()); });
		client.closed.then(function(res) {
			if (opened) throw new Error("open fired");
			if (errors.length !== 1) throw new Error("unexpected errors " + JSON.stringify(errors));
			if (!res.error) throw new Error("closed response has no error");
		});
		`)
		require.NoError(t, err)
	})

	t.Run("invalid stream", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var errors = [];
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-invalid");
		client.on("error", function(err) { errors.push(err.error()); });
		client.closed.then(function() {
			if (errors.length !== 1 || errors[0].indexOf("unknown event: junk") !== 0) {
				throw new Error("unexpected errors " + JSON.stringify(errors));
			}
		});
		`))
		require.NoError(t, err)
	})

	t.Run("unhandled errors are logged, not thrown", func(t *testing.T) {
		t.Parallel()
		test, _, logs := newAsyncTestStateWithLogs(t)

		_, err := test.RunOnEventLoop(`sse.openAsync("INVALID");`)
		require.NoError(t, err)
		require.Len(t, logs.Entries, 1)
		assert.Equal(t, logrus.WarnLevel, logs.LastEntry().Level)
		assert.Contains(t, logs.LastEntry().Message, "sse: unhandled error")
	})

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var errors = [];
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-hang", {timeout: "50ms"});
		client.on("error", function(err) { errors.push(err.error()); });
		client.closed.then(function(res) {
			if (errors.length !== 1 || errors[0].indexOf("Client.Timeout") < 0) {
				throw new Error("unexpected errors " + JSON.stringify(errors));
			}
			if (res.status !== 200 || res.error.indexOf("Client.Timeout") < 0) {
				throw new Error("unexpected response " + JSON.stringify(res));
			}
		});
		`))
		require.NoError(t, err)
	})

	t.Run("handler exception aborts the iteration and closes", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		_, err := test.RunOnEventLoop(sr(`
		var client = sse.openAsync("HTTPBIN_IP_URL/sse-stream");
		client.on("event", function() { throw new Error("handler failed"); });
		`))
		require.ErrorContains(t, err, "handler failed")
	})

	t.Run("invalid arguments", func(t *testing.T) {
		t.Parallel()
		test, sr := newAsyncTestState(t)

		for _, tc := range []struct{ code, msg string }{
			{`sse.openAsync("HTTPBIN_IP_URL/sse", function(client) {})`, "takes no setup function"},
			{`sse.openAsync("HTTPBIN_IP_URL/sse", {}, {})`, "invalid number of arguments"},
			{`sse.openAsync("HTTPBIN_IP_URL/sse", {timeout: "invalid"})`, "invalid sse.open() timeout"},
			{`sse.openAsync("HTTPBIN_IP_URL/sse").on("message", function() {})`, `unknown event "message"`},
			{`sse.openAsync("HTTPBIN_IP_URL/sse").on("event", "not a function")`, "must be a function"},
		} {
			_, err := test.RunOnEventLoop(sr(tc.code))
			require.ErrorContains(t, err, tc.msg, tc.code)
		}
	})
}

func TestReadEventStream(t *testing.T) {
	t.Parallel()

	stream := strings.Join([]string{
		": a comment",
		"id: 1",
		"event: greeting",
		"data: line one",
		"data:line two",
		"",
		"retry: 100",
		"id:2\r",
		"data:  leading space kept\r",
		"\r",
		"bogus field",
		"data",
		"",
		"data: incomplete, no newline at the end",
	}, "\n")

	var events []Event
	var invalid []error
	err := readEventStream(strings.NewReader(stream),
		func(e Event) { events = append(events, e) },
		func(err error) { invalid = append(invalid, err) })

	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, []Event{
		{ID: "1", Comment: "a comment", Name: "greeting", Data: "line one\nline two"},
		{ID: "2", Data: " leading space kept"},
		{Data: ""},
	}, events)
	require.Len(t, invalid, 1)
	assert.Contains(t, invalid[0].Error(), "unknown event: bogus field")
}

func TestReadEventStreamReadError(t *testing.T) {
	t.Parallel()

	readErr := errors.New("connection reset")
	err := readEventStream(io.MultiReader(strings.NewReader("data: x\n\n"), errReader{readErr}),
		func(Event) {}, func(error) {})
	require.ErrorIs(t, err, readErr)
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

func sseStreamHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for i := 1; ; i++ {
			if _, err := fmt.Fprintf(w, "id: %d\ndata: tick-%d\n\n", i, i); err != nil {
				return
			}
			flusher.Flush()
			select {
			case <-req.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	})
}

func sseHangHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() //nolint:forcetypeassert
		<-req.Context().Done()
	})
}
