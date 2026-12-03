package ext_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"github.com/PaulSonOfLars/gotgbot/v2/ext"
)

func TestDispatcherStopIdempotentAndSafeBeforeStart(t *testing.T) {
	for _, tc := range []struct {
		name        string
		maxRoutines int
	}{
		{name: "default", maxRoutines: 0},
		{name: "limited", maxRoutines: 1},
		{name: "unlimited", maxRoutines: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := ext.NewDispatcher(&ext.DispatcherOpts{
				MaxRoutines: tc.maxRoutines,
				Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			// Stopping before Start and stopping twice must not panic.
			d.Stop()
			d.Stop()

			var handled atomic.Int32
			d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, _ *ext.Context) error {
				handled.Add(1)
				return nil
			}})

			updates := make(chan json.RawMessage, 1)
			raw, err := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "hi"}})
			if err != nil {
				t.Fatalf("marshal update: %v", err)
			}
			updates <- raw
			close(updates)

			d.Start(&gotgbot.Bot{}, updates)
			d.Stop()
			if got := handled.Load(); got != 1 {
				t.Fatalf("handled = %d, want 1", got)
			}
		})
	}
}

func TestUpdaterShutdownDrainsInFlightUpdatesWithoutRace(t *testing.T) {
	raw, err := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "hi"}})
	if err != nil {
		t.Fatalf("marshal update: %v", err)
	}
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	for _, tc := range []struct {
		name        string
		maxRoutines int
		bots        int
	}{
		{name: "default_1bot", maxRoutines: ext.DefaultMaxRoutines, bots: 1},
		{name: "limit1_1bot", maxRoutines: 1, bots: 1},
		{name: "unlimited_1bot", maxRoutines: -1, bots: 1},
		{name: "default_2bots", maxRoutines: ext.DefaultMaxRoutines, bots: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for iter := range 40 {
				var handled atomic.Int32
				d := ext.NewDispatcher(&ext.DispatcherOpts{
					MaxRoutines: tc.maxRoutines,
					Logger:      discardLog,
				})
				d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, _ *ext.Context) error {
					handled.Add(1)
					return nil
				}})
				u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})
				handler := u.GetHandlerFunc("/")

				for i := range tc.bots {
					token := "123456:token" + string(rune('a'+i))
					path := "hook" + string(rune('a'+i))
					b := &gotgbot.Bot{Token: token, BotClient: &gotgbot.BaseBotClient{}}
					if err := u.AddWebhook(b, path, nil); err != nil {
						t.Fatalf("iter %d: AddWebhook: %v", iter, err)
					}
					req := httptest.NewRequest(http.MethodPost, "/"+path, bytes.NewReader(raw))
					rec := httptest.NewRecorder()
					handler(rec, req)
					if rec.Code != http.StatusOK {
						t.Fatalf("iter %d: webhook status = %d, want 200", iter, rec.Code)
					}
				}

				if err := u.Stop(); err != nil {
					t.Fatalf("iter %d: Stop: %v", iter, err)
				}
				if got := handled.Load(); got != int32(tc.bots) {
					t.Fatalf("iter %d: Stop returned before all updates were handled: got %d, want %d", iter, got, tc.bots)
				}
				// Second Stop must be idempotent.
				if err := u.Stop(); err != nil {
					t.Fatalf("iter %d: second Stop: %v", iter, err)
				}
			}
		})
	}
}

func TestUpdaterShutdownDrainsLimiterQueuedUpdate(t *testing.T) {
	raw1, _ := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "first"}})
	raw2, _ := json.Marshal(gotgbot.Update{UpdateId: 2, Message: &gotgbot.Message{Text: "second"}})
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	h1Started := make(chan struct{})
	h1Release := make(chan struct{})
	h2Started := make(chan struct{})
	h2Release := make(chan struct{})
	var completed atomic.Int32

	d := ext.NewDispatcher(&ext.DispatcherOpts{
		MaxRoutines: 1,
		Logger:      discardLog,
	})
	d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, ctx *ext.Context) error {
		switch ctx.UpdateId {
		case 1:
			close(h1Started)
			<-h1Release
		case 2:
			close(h2Started)
			<-h2Release
		}
		completed.Add(1)
		return nil
	}})

	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})
	b := &gotgbot.Bot{Token: "123456:queued", BotClient: &gotgbot.BaseBotClient{}}
	if err := u.AddWebhook(b, "hook", nil); err != nil {
		t.Fatalf("AddWebhook: %v", err)
	}
	handler := u.GetHandlerFunc("/")

	// First update occupies the single limiter slot.
	rec1 := httptest.NewRecorder()
	handler(rec1, httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw1)))
	<-h1Started

	// Second update is accepted by Dispatcher.Start and blocks on the full limiter.
	rec2 := httptest.NewRecorder()
	handler(rec2, httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw2)))

	stopped := make(chan error, 1)
	go func() {
		stopped <- u.Stop()
	}()

	// Stop must wait for both updates.
	close(h1Release)
	<-h2Started

	select {
	case err := <-stopped:
		t.Fatalf("Stop returned while second update was still running (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(h2Release)
	if err := <-stopped; err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := completed.Load(); got != 2 {
		t.Fatalf("completed = %d, want 2", got)
	}
}

type stopUnblockedDispatcher struct {
	unblock chan struct{}
	once    sync.Once
}

func (d *stopUnblockedDispatcher) Start(_ *gotgbot.Bot, _ <-chan json.RawMessage) {
	// Intentionally ignores updates channel closure and only exits when Stop is called.
	<-d.unblock
}

func (d *stopUnblockedDispatcher) Stop() {
	d.once.Do(func() { close(d.unblock) })
}

func TestUpdaterStopDoesNotDeadlockCustomDispatcher(t *testing.T) {
	cd := &stopUnblockedDispatcher{unblock: make(chan struct{})}
	u := ext.NewUpdater(cd, &ext.UpdaterOpts{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	b := &gotgbot.Bot{Token: "123456:custom", BotClient: &gotgbot.BaseBotClient{}}
	if err := u.AddWebhook(b, "hook", nil); err != nil {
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
		cd.Stop()
		t.Fatal("Updater.Stop deadlocked waiting for custom UpdateDispatcher")
	}
}

func TestUpdaterIdleAndStopConcurrentAndStopBeforeIdle(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("stop_before_idle", func(t *testing.T) {
		u := ext.NewUpdater(ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog}), &ext.UpdaterOpts{Logger: discardLog})
		if err := u.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		done := make(chan struct{})
		go func() {
			u.Idle()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Idle blocked after Stop had already completed")
		}
	})

	t.Run("concurrent_idle_and_double_stop", func(t *testing.T) {
		for range 30 {
			u := ext.NewUpdater(ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog}), &ext.UpdaterOpts{Logger: discardLog})
			var wg sync.WaitGroup
			wg.Add(3)
			go func() {
				defer wg.Done()
				u.Idle()
			}()
			go func() {
				defer wg.Done()
				_ = u.Stop()
			}()
			go func() {
				defer wg.Done()
				_ = u.Stop()
			}()
			wg.Wait()
		}
	})
}

type blockingBody struct {
	data    []byte
	offset  int
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingBody) Read(p []byte) (int, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	if b.offset >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.offset:])
	b.offset += n
	return n, nil
}

func TestWebhookStopBotWaitsForActiveHandlerWriter(t *testing.T) {
	raw, _ := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "hi"}})
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	var handled atomic.Int32
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, _ *ext.Context) error {
		handled.Add(1)
		return nil
	}})
	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})
	b := &gotgbot.Bot{Token: "123456:wh", BotClient: &gotgbot.BaseBotClient{}}
	if err := u.AddWebhook(b, "hook", nil); err != nil {
		t.Fatalf("AddWebhook: %v", err)
	}
	handler := u.GetHandlerFunc("/")

	body := &blockingBody{
		data:    raw,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	reqDone := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodPost, "/hook", body))
		reqDone <- rec.Code
	}()

	// Wait until the webhook handler has acquired the bot writer and entered io.ReadAll.
	<-body.entered

	stopDone := make(chan bool, 1)
	go func() {
		stopDone <- u.StopBot(b.Token)
	}()

	// StopBot must wait for the in-flight webhook writer before closing updateChan.
	select {
	case <-stopDone:
		t.Fatal("StopBot returned while webhook request was still reading body")
	case <-time.After(30 * time.Millisecond):
	}

	close(body.release)
	if code := <-reqDone; code != http.StatusOK {
		t.Fatalf("webhook status = %d, want 200", code)
	}
	if removed := <-stopDone; !removed {
		t.Fatal("expected StopBot to report bot removed")
	}
	if err := u.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := handled.Load(); got != 1 {
		t.Fatalf("handled = %d, want 1", got)
	}
}

func TestDispatcherConcurrentStopWaitsForInFlightHandler(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	raw, _ := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "hi"}})

	started := make(chan struct{})
	release := make(chan struct{})
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, _ *ext.Context) error {
		close(started)
		<-release
		return nil
	}})

	updates := make(chan json.RawMessage, 1)
	updates <- raw
	close(updates)
	go d.Start(&gotgbot.Bot{}, updates)
	<-started

	stop1 := make(chan struct{})
	stop2 := make(chan struct{})
	go func() { d.Stop(); close(stop1) }()
	go func() { d.Stop(); close(stop2) }()

	select {
	case <-stop1:
		t.Fatal("first Stop returned while handler was still running")
	case <-stop2:
		t.Fatal("second Stop returned while handler was still running")
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	<-stop1
	<-stop2
}

func TestUpdaterConcurrentAddWebhookAndStopNoRaceOrHang(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	for iter := range 40 {
		d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
		u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			b := &gotgbot.Bot{Token: fmt.Sprintf("123456:conc-%d", iter), BotClient: &gotgbot.BaseBotClient{}}
			_ = u.AddWebhook(b, fmt.Sprintf("hook-%d", iter), nil)
		}()
		go func() {
			defer wg.Done()
			_ = u.Stop()
		}()
		wg.Wait()
		// Clean up any bot added after the concurrent Stop.
		if err := u.Stop(); err != nil {
			t.Fatalf("iter %d: final Stop: %v", iter, err)
		}
	}
}

type noopBotClient struct {
	gotgbot.BaseBotClient
}

func (c *noopBotClient) RequestWithContext(ctx context.Context, _, _ string, _ map[string]any, _ *gotgbot.RequestOpts) (json.RawMessage, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestUpdaterConcurrentStartPollingAndStopBotNoRace(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	for iter := range 40 {
		d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
		u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})
		token := fmt.Sprintf("123456:poll-%d", iter)
		b := &gotgbot.Bot{Token: token, BotClient: &noopBotClient{}}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = u.StartPolling(b, nil)
		}()
		go func() {
			defer wg.Done()
			u.StopBot(token)
		}()
		wg.Wait()
		if err := u.Stop(); err != nil {
			t.Fatalf("iter %d: final Stop: %v", iter, err)
		}
	}
}

type nonIdempotentCustomDispatcher struct {
	stopCh chan struct{}
	calls  atomic.Int32
}

func (d *nonIdempotentCustomDispatcher) Start(_ *gotgbot.Bot, _ <-chan json.RawMessage) {
	<-d.stopCh
}

func (d *nonIdempotentCustomDispatcher) Stop() {
	d.calls.Add(1)
	// Intentionally closes without sync.Once to verify Updater.Stop calls it only once.
	close(d.stopCh)
}

func TestUpdaterConcurrentDoubleStopCallsCustomDispatcherOnce(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	cd := &nonIdempotentCustomDispatcher{stopCh: make(chan struct{})}
	u := ext.NewUpdater(cd, &ext.UpdaterOpts{Logger: discardLog})
	b := &gotgbot.Bot{Token: "123456:custom-once", BotClient: &gotgbot.BaseBotClient{}}
	if err := u.AddWebhook(b, "hook", nil); err != nil {
		t.Fatalf("AddWebhook: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	for range 2 {
		go func() {
			defer wg.Done()
			if err := u.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := cd.calls.Load(); got != 1 {
		t.Fatalf("custom dispatcher Stop called %d times, want 1", got)
	}
}

func TestUpdaterRestartAfterStopBlocksIdle(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

	if err := u.Stop(); err != nil {
		t.Fatalf("first Stop: %v", err)
	}

	b := &gotgbot.Bot{Token: "123456:restart", BotClient: &noopBotClient{}}
	if err := u.StartPolling(b, nil); err != nil {
		t.Fatalf("StartPolling after Stop: %v", err)
	}

	idleDone := make(chan struct{})
	go func() {
		u.Idle()
		close(idleDone)
	}()

	select {
	case <-idleDone:
		t.Fatal("Idle returned immediately after restarting Updater")
	case <-time.After(30 * time.Millisecond):
	}

	if err := u.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	select {
	case <-idleDone:
	case <-time.After(time.Second):
		t.Fatal("Idle did not unblock after second Stop")
	}
}

func TestUpdaterStopAllBotsThenStopDrainsQueuedUpdates(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		name := "sequential"
		if concurrent {
			name = "concurrent"
		}
		t.Run(name, func(t *testing.T) {
			discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
			d := ext.NewDispatcher(&ext.DispatcherOpts{
				MaxRoutines: 1,
				Logger:      discardLog,
			})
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

			b := &gotgbot.Bot{Token: "123456:stopall-drain", BotClient: &gotgbot.BaseBotClient{}}
			if err := u.AddWebhook(b, "hook", nil); err != nil {
				t.Fatalf("AddWebhook: %v", err)
			}

			handler := u.GetHandlerFunc("/")
			postUpdate := func(id int64, text string) {
				raw, err := json.Marshal(gotgbot.Update{UpdateId: id, Message: &gotgbot.Message{Text: text}})
				if err != nil {
					t.Fatalf("marshal update %d: %v", id, err)
				}
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw))
				handler(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("POST /hook (%d) status = %d, want 200", id, rec.Code)
				}
			}

			postUpdate(1, "first")
			<-firstStarted

			// Second update is accepted by Dispatcher.Start while the single limiter slot is full.
			postUpdate(2, "second")

			stopAllDone := make(chan struct{})
			stopDone := make(chan error, 1)
			if concurrent {
				go func() {
					u.StopAllBots()
					close(stopAllDone)
				}()
				go func() {
					stopDone <- u.Stop()
				}()
			} else {
				u.StopAllBots()
				close(stopAllDone)
				go func() {
					stopDone <- u.Stop()
				}()
			}

			select {
			case err := <-stopDone:
				t.Fatalf("Stop returned before queued update drained (err=%v, handled=%d)", err, handled.Load())
			case <-time.After(30 * time.Millisecond):
			}

			close(releaseFirst)
			<-stopAllDone
			if err := <-stopDone; err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if got := handled.Load(); got != 2 {
				t.Fatalf("handled = %d, want 2", got)
			}
		})
	}
}

func TestUpdaterStartWebhookConcurrentWithStopAndRollback(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("rollback_on_server_error", func(t *testing.T) {
		d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
		u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})
		b := &gotgbot.Bot{Token: "123456:rollback", BotClient: &gotgbot.BaseBotClient{}}

		if err := u.Stop(); err != nil {
			t.Fatalf("initial Stop: %v", err)
		}

		err := u.StartWebhook(b, "hook", ext.WebhookOpts{CertFile: "only-cert.pem"})
		if !errors.Is(err, ext.ErrMissingCertOrKeyFile) {
			t.Fatalf("StartWebhook err = %v, want %v", err, ext.ErrMissingCertOrKeyFile)
		}

		// A failed StartWebhook must not re-arm Idle() on an already-stopped updater.
		idleDone := make(chan struct{})
		go func() {
			u.Idle()
			close(idleDone)
		}()
		select {
		case <-idleDone:
		case <-time.After(time.Second):
			t.Fatal("Idle blocked after failed StartWebhook on a stopped updater")
		}

		// The failed StartWebhook must not have left the bot registered.
		if err := u.AddWebhook(b, "hook", nil); err != nil {
			t.Fatalf("AddWebhook after failed StartWebhook: %v", err)
		}
		if err := u.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})

	t.Run("concurrent_start_and_stop", func(t *testing.T) {
		for iter := range 10 {
			d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
			u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})
			b := &gotgbot.Bot{Token: fmt.Sprintf("123456:wh-race-%d", iter), BotClient: &gotgbot.BaseBotClient{}}

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = u.StartWebhook(b, "hook", ext.WebhookOpts{ListenAddr: "127.0.0.1:0"})
			}()
			go func() {
				defer wg.Done()
				if err := u.Stop(); err != nil {
					t.Errorf("iter %d: concurrent Stop: %v", iter, err)
				}
			}()
			wg.Wait()
			if err := u.Stop(); err != nil {
				t.Fatalf("iter %d: final Stop: %v", iter, err)
			}
		}
	})
}

func TestUpdaterAddBotDuringStopDrainKeepsIdleBlocked(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

	bot1Started := make(chan struct{})
	releaseBot1 := make(chan struct{})
	bot2Started := make(chan struct{})
	releaseBot2 := make(chan struct{})
	var bot2Handled atomic.Int32

	d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, ctx *ext.Context) error {
		switch ctx.Update.UpdateId {
		case 1:
			close(bot1Started)
			<-releaseBot1
		case 2:
			close(bot2Started)
			<-releaseBot2
			bot2Handled.Add(1)
		}
		return nil
	}})

	b1 := &gotgbot.Bot{Token: "123456:bot1", BotClient: &gotgbot.BaseBotClient{}}
	b2 := &gotgbot.Bot{Token: "123456:bot2", BotClient: &gotgbot.BaseBotClient{}}
	if err := u.AddWebhook(b1, "hook1", nil); err != nil {
		t.Fatalf("AddWebhook(b1): %v", err)
	}

	handler := u.GetHandlerFunc("/")
	postUpdate := func(path string, id int64, text string) int {
		raw, err := json.Marshal(gotgbot.Update{UpdateId: id, Message: &gotgbot.Message{Text: text}})
		if err != nil {
			t.Fatalf("marshal update %d: %v", id, err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		handler(rec, req)
		return rec.Code
	}

	if code := postUpdate("/hook1", 1, "b1"); code != http.StatusOK {
		t.Fatalf("POST /hook1 status = %d, want 200", code)
	}
	<-bot1Started

	idleDone := make(chan struct{})
	go func() {
		u.Idle()
		close(idleDone)
	}()

	// First Stop removes b1 and blocks in Dispatcher.Stop waiting for b1's handler.
	stop1Done := make(chan error, 1)
	go func() {
		stop1Done <- u.Stop()
	}()

	// Wait until b1 has been removed by Stop(), then register b2 during the drain.
	deadline := time.Now().Add(time.Second)
	for {
		if code := postUpdate("/hook1", 99, "probe"); code == http.StatusNotFound {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for Stop() to remove b1")
		}
		time.Sleep(time.Millisecond)
	}

	if err := u.AddWebhook(b2, "hook2", nil); err != nil {
		t.Fatalf("AddWebhook(b2) during Stop drain: %v", err)
	}

	close(releaseBot1)
	if err := <-stop1Done; err != nil {
		t.Fatalf("first Stop: %v", err)
	}

	// b2 is still active, so Idle() must stay blocked.
	select {
	case <-idleDone:
		t.Fatal("Idle returned while newly registered bot2 is still active")
	case <-time.After(30 * time.Millisecond):
	}

	if code := postUpdate("/hook2", 2, "b2"); code != http.StatusOK {
		t.Fatalf("POST /hook2 status = %d, want 200", code)
	}
	<-bot2Started

	stop2Done := make(chan error, 1)
	go func() {
		stop2Done <- u.Stop()
	}()

	// Second Stop must invoke Dispatcher.Stop and wait for b2's handler.
	select {
	case err := <-stop2Done:
		t.Fatalf("second Stop returned before b2 handler finished (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseBot2)
	if err := <-stop2Done; err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if got := bot2Handled.Load(); got != 1 {
		t.Fatalf("bot2Handled = %d, want 1", got)
	}
	select {
	case <-idleDone:
	case <-time.After(time.Second):
		t.Fatal("Idle did not unblock after second Stop")
	}
}

func TestUpdaterHandlerCallingStartServerDuringStopDoesNotDeadlock(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

	handlerStarted := make(chan struct{})
	proceedStartServer := make(chan struct{})
	d.AddHandler(ext.DummyHandler{F: func(_ *gotgbot.Bot, _ *ext.Context) error {
		close(handlerStarted)
		<-proceedStartServer
		// Calling StartServer while Stop() is waiting in Dispatcher.Stop() must not deadlock.
		_ = u.StartServer(ext.WebhookOpts{ListenAddr: "127.0.0.1:0"})
		return nil
	}})

	b := &gotgbot.Bot{Token: "123456:handler-srv", BotClient: &gotgbot.BaseBotClient{}}
	if err := u.AddWebhook(b, "hook", nil); err != nil {
		t.Fatalf("AddWebhook: %v", err)
	}

	raw, err := json.Marshal(gotgbot.Update{UpdateId: 1, Message: &gotgbot.Message{Text: "go"}})
	if err != nil {
		t.Fatalf("marshal update: %v", err)
	}
	rec := httptest.NewRecorder()
	u.GetHandlerFunc("/")(rec, httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw)))
	<-handlerStarted

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- u.Stop()
	}()

	// Wait until Stop() has removed the bot and entered Dispatcher.Stop().
	deadline := time.Now().Add(time.Second)
	for {
		probe := httptest.NewRecorder()
		u.GetHandlerFunc("/")(probe, httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(raw)))
		if probe.Code == http.StatusNotFound {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for Stop() to remove bot")
		}
		time.Sleep(time.Millisecond)
	}

	close(proceedStartServer)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop deadlocked with handler calling StartServer")
	}

	// Clean up any server started by the handler.
	if err := u.Stop(); err != nil {
		t.Fatalf("final Stop: %v", err)
	}
}

type recordingBotClient struct {
	noopBotClient
	mu    sync.Mutex
	calls []string
}

func (c *recordingBotClient) RequestWithContext(ctx context.Context, token string, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	if method == "setWebhook" {
		c.mu.Lock()
		c.calls = append(c.calls, fmt.Sprintf("%s=%v", token, params["url"]))
		c.mu.Unlock()
		return json.RawMessage(`true`), nil
	}
	return c.noopBotClient.RequestWithContext(ctx, token, method, params, opts)
}

func TestUpdaterSetAllBotWebhooksSkipsPollingBots(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

	client := &recordingBotClient{}
	webhookBot := &gotgbot.Bot{Token: "111:webhook", BotClient: client}
	pollingBot := &gotgbot.Bot{Token: "222:polling", BotClient: client}

	if err := u.AddWebhook(webhookBot, "/", nil); err != nil {
		t.Fatalf("AddWebhook: %v", err)
	}
	if err := u.StartPolling(pollingBot, nil); err != nil {
		t.Fatalf("StartPolling: %v", err)
	}
	defer func() {
		if err := u.Stop(); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	if err := u.SetAllBotWebhooks("https://example.com", nil); err != nil {
		t.Fatalf("SetAllBotWebhooks: %v", err)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.calls) != 1 || client.calls[0] != "111:webhook=https://example.com/" {
		t.Fatalf("setWebhook calls = %v, want [111:webhook=https://example.com/]", client.calls)
	}
}

func TestUpdaterStartServerAfterStopBlocksIdle(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := ext.NewDispatcher(&ext.DispatcherOpts{Logger: discardLog})
	u := ext.NewUpdater(d, &ext.UpdaterOpts{Logger: discardLog})

	if err := u.Stop(); err != nil {
		t.Fatalf("first Stop: %v", err)
	}
	if err := u.StartServer(ext.WebhookOpts{ListenAddr: "127.0.0.1:0"}); err != nil {
		t.Fatalf("StartServer after Stop: %v", err)
	}

	idleDone := make(chan struct{})
	go func() {
		u.Idle()
		close(idleDone)
	}()

	select {
	case <-idleDone:
		t.Fatal("Idle returned immediately while restarted webhook server is running")
	case <-time.After(30 * time.Millisecond):
	}

	if err := u.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	select {
	case <-idleDone:
	case <-time.After(time.Second):
		t.Fatal("Idle did not unblock after second Stop")
	}
}
