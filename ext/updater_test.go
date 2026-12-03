package ext_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"github.com/PaulSonOfLars/gotgbot/v2/ext"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers/filters/message"
)

func TestUpdaterThrowsErrorWhenSameWebhookAddedTwice(t *testing.T) {
	b := &gotgbot.Bot{
		User:      gotgbot.User{},
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.AddWebhook(b, "test", nil)
	if err != nil {
		t.Errorf("failed to add webhook: %v", err)
		return
	}

	// Adding a second time should throw an error
	err = u.AddWebhook(b, "test", nil)
	if err == nil {
		t.Errorf("should have failed to add the same webhook twice, but didnt")
		return
	}
}

func TestUpdaterSupportsWebhookReAdding(t *testing.T) {
	b := &gotgbot.Bot{
		User:      gotgbot.User{},
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.AddWebhook(b, "test", nil)
	if err != nil {
		t.Errorf("failed to add webhook: %v", err)
		return
	}

	ok := u.StopBot(b.Token)
	if !ok {
		t.Errorf("failed to stop bot: %v", err)
		return
	}

	// Should be able to re-add the bot now
	err = u.AddWebhook(b, "test", nil)
	if err != nil {
		t.Errorf("Failed to re-add a previously removed bot: %v", err)
		return
	}
}

// This test is a bit strange, as it tries to test concurrency events. Which means it relies on awkward timing
// situations. To try and mitigate this, we run it multiple times in parallel; hoping this will help catch any issues.
// The idea is that we want to be able to test getUpdates both BEFORE as well as AFTER the bot has been stopped.
// Execution flow is:
// - polling is started
// - getUpdates receives "stop" message. Keeps running on loop with a 1s delay.
// - dispatcher processes stop message; calls updater.stopBot, thus closing channels, removing from bot map, and stopping dispatcher.
// - getUpdates receives message again, 1s later; but updater+dispatcher channels are already closed by then.
// - IF not concurrently safe; we get a panic. Else, works fine!
// - Since updater channels are closed, messages should not be processed.
//
// NOTE: IF THIS FAILS, IT IS NOT A FLAKE! Investigate!
func TestUpdaterPollingConcurrency(t *testing.T) {
	for i := range 5 {
		t.Run(fmt.Sprintf("run_%d", i), func(t *testing.T) {
			concurrentTest(t)
		})
	}
}

func concurrentTest(t *testing.T) {
	// we run it in parallel so that we get all the perks
	t.Parallel()

	delay := time.Second
	server := basicTestServer(t, map[string]*testEndpoint{
		"getUpdates": {
			delay: delay,
			replies: []string{
				`{"ok": true, "result": [{"message": {"text": "stop"}}]}`,
			},
			reply: `{"ok": true, "result": []}`,
		},
		"deleteWebhook": {reply: `{"ok": true, "result": true}`},
	})
	defer server.Close()

	reqOpts := &gotgbot.RequestOpts{
		APIURL:  server.URL,
		Timeout: delay * 2,
	}

	b := &gotgbot.Bot{
		User:      gotgbot.User{},
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{MaxRoutines: 1})
	u := ext.NewUpdater(d, nil)

	wg := sync.WaitGroup{}
	wg.Add(1)

	d.AddHandler(handlers.NewMessage(message.Contains("stop"), func(b *gotgbot.Bot, ctx *ext.Context) error {
		if !u.StopBot(b.Token) {
			t.Errorf("Could not stop bot!")
		}
		// Make sure we mark this method as having run only once.
		// (if run twice, we get a panic)
		wg.Done()
		return nil
	}))

	err := u.StartPolling(b, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err != nil {
		t.Errorf("failed to start polling: %v", err)
		return
	}

	wg.Wait()
	time.Sleep(delay * 2)
}

func TestUpdater_StopBot(t *testing.T) {
	server := basicTestServer(t, map[string]*testEndpoint{
		"getUpdates": {
			delay: time.Second * 3, // server close will take 3s
			reply: `{"ok": true, "result": []}`,
		},
	})
	defer server.Close()

	reqOpts := &gotgbot.RequestOpts{
		APIURL:  server.URL,
		Timeout: time.Second * 4,
	}

	b := &gotgbot.Bot{
		User:      gotgbot.User{},
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{MaxRoutines: 1})
	u := ext.NewUpdater(d, nil)

	err := u.StartPolling(b, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err != nil {
		t.Errorf("failed to start polling: %v", err)
		return
	}

	// sleep to ensure polling is fully underway
	time.Sleep(time.Millisecond * 500)

	// Should still have lots of time until timeout, so... kill the bots.
	start := time.Now()
	u.StopAllBots()

	// If it took longer than 1ms then we know something went wrong; ctx should've stopped immediately.
	since := time.Since(start)
	t.Logf("stopping took %dms", since.Milliseconds())
	if since > 5*time.Millisecond {
		t.Errorf("stopping all bots took %dms; shouldve taken less than 1ms", since.Milliseconds())
	}
}

func TestUpdaterDisallowsEmptyWebhooks(t *testing.T) {
	b := &gotgbot.Bot{
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.AddWebhook(b, "", nil)
	if !errors.Is(err, ext.ErrEmptyPath) {
		t.Errorf("Expected an empty path error trying to add an empty webhook : %v", err)
		return
	}
}

func TestUpdater_GetHandlerFunc(t *testing.T) {
	b := &gotgbot.Bot{
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	type args struct {
		urlPath       string
		opts          *ext.AddWebhookOpts
		httpResponse  int
		handlerPrefix string
		requestPath   string // Should start with '/'
		headers       map[string]string
	}
	tests := []struct {
		name string
		args args
	}{
		{
			name: "simple path",
			args: args{
				urlPath:       "123:hello",
				httpResponse:  http.StatusOK,
				handlerPrefix: "/",
				requestPath:   "/123:hello",
			},
		}, {
			name: "slash prefixed path",
			args: args{
				urlPath:       "/123:hello",
				httpResponse:  http.StatusOK,
				handlerPrefix: "/",
				requestPath:   "/123:hello",
			},
		}, {
			name: "using subpath",
			args: args{
				urlPath:       "123:hello",
				httpResponse:  http.StatusOK,
				handlerPrefix: "/test/",
				requestPath:   "/test/123:hello",
			},
		}, {
			name: "unknown path",
			args: args{
				urlPath:       "123:hello",
				httpResponse:  http.StatusNotFound,
				handlerPrefix: "/",
				requestPath:   "/this-path-doesnt-exist",
			},
		}, {
			name: "missing secret token",
			args: args{
				urlPath: "123:hello",
				opts: &ext.AddWebhookOpts{
					SecretToken: "secret",
				},
				httpResponse:  http.StatusUnauthorized,
				handlerPrefix: "/",
				requestPath:   "/123:hello",
			},
		}, {
			name: "matching secret token",
			args: args{
				urlPath: "123:hello",
				opts: &ext.AddWebhookOpts{
					SecretToken: "secret",
				},
				httpResponse:  http.StatusOK,
				handlerPrefix: "/",
				requestPath:   "/123:hello",
				headers: map[string]string{
					"X-Telegram-Bot-Api-Secret-Token": "secret",
				},
			},
		}, {
			name: "invalid secret token",
			args: args{
				urlPath: "123:hello",
				opts: &ext.AddWebhookOpts{
					SecretToken: "secret",
				},
				httpResponse:  http.StatusUnauthorized,
				handlerPrefix: "/",
				requestPath:   "/123:hello",
				headers: map[string]string{
					"X-Telegram-Bot-Api-Secret-Token": "wrong",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := ext.NewDispatcher(nil)
			u := ext.NewUpdater(d, nil)

			if err := u.AddWebhook(b, tt.args.urlPath, tt.args.opts); err != nil {
				t.Errorf("failed to add webhook: %v", err)
				return
			}

			s := httptest.NewServer(u.GetHandlerFunc(tt.args.handlerPrefix))
			url := s.URL + tt.args.requestPath
			// We pass {} to satisfy JSON handling
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, strings.NewReader("{}"))
			if err != nil {
				t.Errorf("Failed to build request, should have worked: %v", err.Error())
				return
			}

			for k, v := range tt.args.headers {
				req.Header.Set(k, v)
			}

			r, err := s.Client().Do(req)
			if err != nil {
				t.Fatal()
			}

			defer r.Body.Close()
			if r.StatusCode != tt.args.httpResponse {
				t.Errorf("Expected code %d, got %d", tt.args.httpResponse, r.StatusCode)
				return
			}
		})
	}
}

func TestUpdaterAllowsWebhookDeletion(t *testing.T) {
	server := basicTestServer(t, map[string]*testEndpoint{
		"getUpdates":    {reply: `{"ok": true}`},
		"deleteWebhook": {reply: `{"ok": true, "result": true}`},
	})
	defer server.Close()

	reqOpts := &gotgbot.RequestOpts{
		APIURL: server.URL,
	}

	b := &gotgbot.Bot{
		Token: "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{
			DefaultRequestOpts: reqOpts,
		},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.StartPolling(b, &ext.PollingOpts{
		EnableWebhookDeletion: true,
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err != nil {
		t.Errorf("failed to start long poll on first bot: %v", err)
		return
	}

	err = u.Stop()
	if err != nil {
		t.Errorf("failed to stop updater: %v", err)
		return
	}
}

func TestUpdaterSupportsTwoPollingBots(t *testing.T) {
	server := basicTestServer(t, map[string]*testEndpoint{
		"getUpdates": {reply: `{"ok": true, "result": []}`},
	})
	defer server.Close()

	reqOpts := &gotgbot.RequestOpts{
		APIURL: server.URL,
	}

	b1 := &gotgbot.Bot{
		Token: "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{
			DefaultRequestOpts: reqOpts,
		},
	}
	b2 := &gotgbot.Bot{
		Token: "SOME_OTHER_TOKEN",
		BotClient: &gotgbot.BaseBotClient{
			DefaultRequestOpts: reqOpts,
		},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.StartPolling(b1, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err != nil {
		t.Errorf("failed to start long poll on first bot: %v", err)
		return
	}

	// Adding a second time should throw an error
	err = u.StartPolling(b2, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err != nil {
		t.Errorf("should be able to add two different polling bots")
		return
	}

	err = u.Stop()
	if err != nil {
		t.Errorf("failed to stop updater: %v", err)
		return
	}
}

func TestUpdaterThrowsErrorWhenSameLongPollAddedTwice(t *testing.T) {
	server := basicTestServer(t, map[string]*testEndpoint{
		"getUpdates": {reply: `{"ok": true, "result": []}`},
	})
	defer server.Close()

	reqOpts := &gotgbot.RequestOpts{
		APIURL: server.URL,
	}

	b := &gotgbot.Bot{
		Token: "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{
			DefaultRequestOpts: reqOpts,
		},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.StartPolling(b, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err != nil {
		t.Errorf("failed to start long poll: %v", err)
		return
	}

	// Adding a second time should throw an error
	err = u.StartPolling(b, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			RequestOpts: reqOpts,
		},
	})
	if err == nil {
		t.Errorf("should have failed to start the same long poll twice, but didnt")
		return
	}

	err = u.Stop()
	if err != nil {
		t.Errorf("failed to stop updater: %v", err)
		return
	}
}

func TestUpdaterSupportsLongPollReAdding(t *testing.T) {
	server := basicTestServer(t, map[string]*testEndpoint{
		"getUpdates": {reply: `{"ok": true, "result": []}`},
	})
	defer server.Close()

	reqOpts := &gotgbot.RequestOpts{
		APIURL: server.URL,
	}

	b := &gotgbot.Bot{
		User:  gotgbot.User{},
		Token: "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{
			DefaultRequestOpts: reqOpts,
		},
	}

	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	err := u.StartPolling(b, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{RequestOpts: reqOpts},
	})
	if err != nil {
		t.Errorf("failed to start longpoll: %v", err)
		return
	}

	ok := u.StopBot(b.Token)
	if !ok {
		t.Errorf("failed to stop bot: %v", err)
		return
	}

	// Should be able to re-add the bot now
	err = u.StartPolling(b, &ext.PollingOpts{
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{RequestOpts: reqOpts},
	})
	if err != nil {
		t.Errorf("Failed to re-start a previously removed bot: %v", err)
		return
	}

	err = u.Stop()
	if err != nil {
		t.Errorf("failed to stop updater: %v", err)
		return
	}
}

type testEndpoint struct {
	delay time.Duration
	// Will reply these until we run out of replies, at which point we repeat "reply"
	replies []string
	idx     atomic.Int32
	// default reply
	reply string
}

func basicTestServer(t *testing.T, methods map[string]*testEndpoint) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pathItems := strings.Split(r.URL.Path, "/")
		lastItem := pathItems[len(pathItems)-1]
		t.Logf("Received API call to '%s'", lastItem)

		out, ok := methods[lastItem]
		if ok {
			if out.delay != 0 {
				time.Sleep(out.delay)
			}
			count := int(out.idx.Add(1) - 1)
			if len(out.replies) != 0 && len(out.replies) > count {
				fmt.Fprint(w, out.replies[count])
			} else {
				fmt.Fprint(w, out.reply)
			}
			return
		}

		t.Errorf("Unknown API endpoint: '%s'", lastItem)
		bs, err := json.Marshal(gotgbot.Response{
			Ok:          false,
			ErrorCode:   400,
			Description: "unknown test method: " + r.URL.Path,
		})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusBadRequest)
		w.Write(bs)
	}))

	return srv
}

func BenchmarkUpdaterMultibots(b *testing.B) {
	// Note: This benchmark skips the JSON marshal/unmarshal steps to get an accurate idea of how well the multibot
	//  features work.
	b.Run("single", func(b *testing.B) {
		benchmarkUpdaterWithNBots(b, 1)
	})
	b.Run("ten", func(b *testing.B) {
		benchmarkUpdaterWithNBots(b, 10)
	})
	b.Run("hundred", func(b *testing.B) {
		benchmarkUpdaterWithNBots(b, 100)
	})
	b.Run("thousand", func(b *testing.B) {
		benchmarkUpdaterWithNBots(b, 1000)
	})
}

func benchmarkUpdaterWithNBots(b *testing.B, numBot int) {
	d := ext.NewDispatcher(nil)
	u := ext.NewUpdater(d, nil)

	wg := sync.WaitGroup{}
	d.AddHandler(ext.DummyHandler{F: func(b *gotgbot.Bot, ctx *ext.Context) error {
		wg.Done()
		return nil
	}})

	for i := range numBot {
		token := strconv.Itoa(i)
		err := u.AddWebhook(&gotgbot.Bot{
			Token:     token,
			BotClient: &gotgbot.BaseBotClient{},
		}, token, nil)
		if err != nil {
			b.Fatalf("failed to add webhook for bot: %s", err.Error())
		}
	}

	for i := 0; i < b.N; i++ {
		wg.Add(1)
		token := strconv.Itoa(i % numBot)

		go func() {
			err := u.InjectUpdate(token, gotgbot.Update{Message: &gotgbot.Message{Text: "test"}})
			if err != nil {
				b.Error("failed to send manual update: %w", err)
				b.Fail()
			}
		}()
	}

	wg.Wait()
	d.Stop()
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find a free port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("failed to release port: %v", err)
	}
	return addr
}

func TestUpdaterStartServerTwiceDoesNotLeakListener(t *testing.T) {
	d := ext.NewDispatcher(&ext.DispatcherOpts{})
	u := ext.NewUpdater(d, nil)

	if err := u.StartServer(ext.WebhookOpts{ListenAddr: freeLocalAddr(t)}); err != nil {
		t.Fatalf("failed to start first server: %v", err)
	}
	defer func() {
		if err := u.Stop(); err != nil {
			t.Errorf("failed to stop updater: %v", err)
		}
	}()

	secondAddr := freeLocalAddr(t)
	err := u.StartServer(ext.WebhookOpts{ListenAddr: secondAddr})
	if !errors.Is(err, ext.ErrExpectedEmptyServer) {
		t.Fatalf("expected ErrExpectedEmptyServer, got: %v", err)
	}

	// The rejected call must not leave its listener open.
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", secondAddr)
	if err != nil {
		t.Fatalf("rejected StartServer call left %s bound: %v", secondAddr, err)
	}
	_ = ln.Close()
}

func TestUpdaterShutdownDrainsInFlightUpdates(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	raw, _ := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "hi"}})

	for _, maxRoutines := range []int{0, 1, -1} {
		for iter := range 20 {
			d := ext.NewDispatcher(&ext.DispatcherOpts{MaxRoutines: maxRoutines, Logger: discardLog})
			u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

			var handled atomic.Int32
			d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, _ *ext.Context) error {
				handled.Add(1)
				return nil
			}})

			b := &gotgbot.Bot{Token: fmt.Sprintf("123:drain-%d-%d", maxRoutines, iter), BotClient: &gotgbot.BaseBotClient{}}
			if err := u.AddWebhook(b, "hook", nil); err != nil {
				t.Fatalf("AddWebhook: %v", err)
			}

			h := u.GetHandlerFunc("/")
			const total = 4
			for range total {
				rec := httptest.NewRecorder()
				h(rec, httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw)))
				if rec.Code != http.StatusOK {
					t.Fatalf("POST /hook status = %d, want 200", rec.Code)
				}
			}
			// Immediately stop while Dispatcher.Start is still dispatching the last update.
			if err := u.Stop(); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if handled.Load() != total {
				t.Fatalf("maxRoutines=%d iter=%d: handled=%d != %d", maxRoutines, iter, handled.Load(), total)
			}
		}
	}
}

func TestUpdaterStopAllBotsThenStopDrainsQueuedUpdates(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, concurrent := range []bool{false, true} {
		d := ext.NewDispatcher(&ext.DispatcherOpts{MaxRoutines: 1, Logger: discardLog})
		u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var handled atomic.Int32
		d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, ctx *ext.Context) error {
			if ctx.Update.UpdateId == 1 {
				close(firstStarted)
				<-releaseFirst
			}
			handled.Add(1)
			return nil
		}})

		b := &gotgbot.Bot{Token: "123:stopall-drain", BotClient: &gotgbot.BaseBotClient{}}
		if err := u.AddWebhook(b, "hook", nil); err != nil {
			t.Fatalf("AddWebhook: %v", err)
		}
		h := u.GetHandlerFunc("/")
		post := func(id int64) {
			raw, _ := json.Marshal(gotgbot.Update{UpdateId: id, Message: &gotgbot.Message{Text: "x"}})
			h(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw)))
		}
		post(1)
		<-firstStarted
		post(2)

		stopAllDone := make(chan struct{})
		stopDone := make(chan error, 1)
		if concurrent {
			go func() { u.StopAllBots(); close(stopAllDone) }()
			go func() { stopDone <- u.Stop() }()
		} else {
			u.StopAllBots()
			close(stopAllDone)
			go func() { stopDone <- u.Stop() }()
		}
		select {
		case err := <-stopDone:
			t.Fatalf("Stop returned before queued update drained (concurrent=%v, err=%v)", concurrent, err)
		case <-time.After(30 * time.Millisecond):
		}
		close(releaseFirst)
		<-stopAllDone
		if err := <-stopDone; err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if handled.Load() != 2 {
			t.Fatalf("concurrent=%v: handled=%d, want 2", concurrent, handled.Load())
		}
	}
}

type customStopDispatcher struct{ stopCh chan struct{} }

func (d *customStopDispatcher) Start(_ *gotgbot.Bot, _ <-chan json.RawMessage) { <-d.stopCh }
func (d *customStopDispatcher) Stop()                                          { close(d.stopCh) }

func TestUpdaterStopDoesNotDeadlockCustomDispatcher(t *testing.T) {
	u := ext.NewUpdater(&customStopDispatcher{stopCh: make(chan struct{})}, nil)
	if err := u.AddWebhook(&gotgbot.Bot{Token: "123:custom", BotClient: &gotgbot.BaseBotClient{}}, "hook", nil); err != nil {
		t.Fatalf("AddWebhook: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- u.Stop() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop deadlocked on custom UpdateDispatcher")
	}
}
