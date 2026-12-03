package ext

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"
)

var (
	ErrMissingCertOrKeyFile = errors.New("missing certfile or keyfile")
	ErrExpectedEmptyServer  = errors.New("expected server to be nil")
	ErrNotFound             = errors.New("not found")
	ErrEmptyPath            = errors.New("empty path")
)

type ErrorFunc func(error)

type Updater struct {
	// Dispatcher is where all the incoming updates are sent to be processed.
	// The Dispatcher runs in a separate goroutine, allowing for parallel update processing and dispatching.
	// Once the Updater has received an update, it sends it to the Dispatcher over a JSON channel.
	Dispatcher UpdateDispatcher

	// UnhandledErrFunc provides more flexibility for dealing with previously unhandled errors, such as failures to get
	// updates (when long-polling), or failures to unmarshal.
	// If nil, the error goes to the logger.
	UnhandledErrFunc ErrorFunc
	// Logger specifies an optional logger for unexpected behavior from handlers.
	Logger *slog.Logger

	// stopIdling is the channel that blocks the main thread from exiting, to keep the bots running.
	stopIdling chan struct{}
	// stopMu protects stopIdling, stopped, dispatcherStopped, and lastStoppedSeq across Idle, Stop, and bot registration.
	stopMu sync.Mutex
	// stopped records whether Stop has completed for the latest registration sequence and closed stopIdling.
	stopped bool
	// dispatcherStopped records whether Stop has already invoked Dispatcher.Stop for lastStoppedSeq.
	dispatcherStopped bool
	// lastStoppedSeq is the bot registration sequence covered by the last Dispatcher.Stop call.
	lastStoppedSeq uint64
	// stopCallMu serializes concurrent Updater.Stop calls so every caller waits for full shutdown.
	stopCallMu sync.Mutex
	// serverMu protects webhookServer without being held across blocking shutdown waits.
	serverMu sync.Mutex
	// webhookServer is the server in charge of receiving all incoming webhook updates.
	webhookServer *http.Server

	// botMapping keeps track of the data required for each bot, in a thread-safe manner.
	botMapping botMapping
}

// UpdaterOpts defines various fields that can be changed to configure a new Updater.
type UpdaterOpts struct {
	// UnhandledErrFunc provides more flexibility for dealing with previously unhandled errors, such as failures to get
	// updates (when long-polling), or failures to unmarshal.
	// If nil, the error goes to the logger.
	UnhandledErrFunc ErrorFunc
	// Logger specifies an optional logger for unexpected behavior from handlers.
	Logger *slog.Logger
}

// NewUpdater Creates a new Updater, as well as a Dispatcher and any optional updater configurations (via UpdaterOpts).
func NewUpdater(dispatcher UpdateDispatcher, opts *UpdaterOpts) *Updater {
	var unhandledErrFunc ErrorFunc
	logger := slog.Default()

	if opts != nil {
		logger = iftrue(opts.Logger == nil, logger, opts.Logger)
		unhandledErrFunc = opts.UnhandledErrFunc
	}

	return &Updater{
		Dispatcher:       dispatcher,
		UnhandledErrFunc: unhandledErrFunc,
		Logger:           logger.With("component", "updater"),
		botMapping:       botMapping{},
	}
}

// PollingOpts represents the optional values to start long polling.
type PollingOpts struct {
	// DropPendingUpdates toggles whether to drop updates which were sent before the bot was started.
	// This also implicitly enables webhook deletion.
	DropPendingUpdates bool
	// EnableWebhookDeletion deletes any existing webhooks to ensure that the updater works fine.
	EnableWebhookDeletion bool
	// GetUpdatesOpts represents the opts passed to GetUpdates.
	// Note: It is recommended you edit the values here when running in production environments.
	// Suggestions include:
	//    - Changing the "GetUpdatesOpts.AllowedUpdates" to only refer to updates relevant to your bot's functionality.
	//    - Using a non-0 "GetUpdatesOpts.Timeout" value. This is how "long" telegram will hold the long-polling call
	//    while waiting for new messages. A value of 0 causes telegram to reply immediately, which will then cause
	//    your bot to immediately ask for more updates. While this can seem fine, it will eventually causing
	//    telegram to delay your requests when left running over longer periods. If you are seeing lots
	//    of "context deadline exceeded" errors on GetUpdates, this is likely the cause.
	//    Keep in mind that a timeout of 10 does not mean you only get updates every 10s; by the nature of
	//    long-polling, Telegram responds to your request as soon as new messages are available.
	//    When setting this, it is recommended you set your PollingOpts.Timeout value to be slightly bigger (eg, +1).
	GetUpdatesOpts *gotgbot.GetUpdatesOpts
}

// StartPolling starts polling updates from telegram using getUpdates long-polling.
// See PollingOpts for optional values to set in production environments.
func (u *Updater) StartPolling(b *gotgbot.Bot, opts *PollingOpts) error {
	// This logic is currently mostly duplicated over from the generated getUpdates code.
	// This is a performance improvement to avoid:
	//  - needing to re-allocate new url.values structs.
	//  - needing to convert the 'opt' values to strings.
	//  - unnecessary unmarshalling of multiple full Update structs.
	v := map[string]any{}
	var reqOpts *gotgbot.RequestOpts

	if opts != nil {
		if opts.EnableWebhookDeletion || opts.DropPendingUpdates {
			// For polling to work, we want to make sure we don't have an existing webhook.
			// Extra perk - we can also use this to drop pending updates!
			_, err := b.DeleteWebhook(&gotgbot.DeleteWebhookOpts{
				DropPendingUpdates: opts.DropPendingUpdates,
				RequestOpts:        reqOpts,
			})
			if err != nil {
				return fmt.Errorf("failed to delete webhook: %w", err)
			}
		}

		if updateOpts := opts.GetUpdatesOpts; updateOpts != nil {
			if updateOpts.RequestOpts != nil {
				reqOpts = updateOpts.RequestOpts
			}

			if updateOpts.Offset != 0 {
				v["offset"] = strconv.FormatInt(updateOpts.Offset, 10)
			}
			if updateOpts.Limit != 0 {
				v["limit"] = strconv.FormatInt(updateOpts.Limit, 10)
			}
			if updateOpts.Timeout != 0 {
				v["timeout"] = strconv.FormatInt(updateOpts.Timeout, 10)
			}
			if updateOpts.AllowedUpdates != nil {
				bs, err := json.Marshal(updateOpts.AllowedUpdates)
				if err != nil {
					return fmt.Errorf("failed to marshal field allowed_updates: %w", err)
				}
				v["allowed_updates"] = string(bs)
			}
		}
	}

	ctx, closeFn := context.WithCancel(context.Background())

	builtIn, dispatcherDone := u.prepareDispatcher()
	bData, err := u.botMapping.addPollingBot(b, closeFn, dispatcherDone, 1)
	if err != nil {
		closeFn()
		return fmt.Errorf("failed to add bot with long polling: %w", err)
	}

	u.markRunning(bData.addSeq)
	u.launchDispatcher(builtIn, dispatcherDone, b, bData.updateChan)

	go func() {
		// defer, so it gets called even in case of panics.
		defer bData.updateWriterControl.Done()

		u.pollingLoop(ctx, bData, reqOpts, v)
	}()

	return nil
}

func (u *Updater) pollingLoop(ctx context.Context, bData *botData, opts *gotgbot.RequestOpts, v map[string]any) {
	for {
		// Check if updater loop has been terminated.
		if bData.shouldStopUpdates() {
			return
		}

		// Manually craft the getUpdate calls to improve memory management, reduce json parsing overheads, and
		// unnecessary reallocation of url.Values in the polling loop.
		r, err := bData.bot.RequestWithContext(ctx, "getUpdates", v, opts)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				// context cancelled; means the bot was stopped gracefully through Updater.StopBot
				return
			}

			if u.UnhandledErrFunc != nil {
				u.UnhandledErrFunc(err)
			} else {
				u.Logger.Error("failed to get updates; sleeping 1s", "error", err)
				time.Sleep(time.Second)
			}
			continue

		} else if len(r) == 0 {
			continue
		}

		var rawUpdates []json.RawMessage
		if err := json.Unmarshal(r, &rawUpdates); err != nil {
			if u.UnhandledErrFunc != nil {
				u.UnhandledErrFunc(err)
			} else {
				u.Logger.Error("failed to unmarshal updates", "error", err)
			}
			continue
		}

		if len(rawUpdates) == 0 {
			continue
		}

		var lastUpdate struct {
			UpdateId int64 `json:"update_id"`
		}

		// Only unmarshal the last update, so we can get the next update ID.
		if err := json.Unmarshal(rawUpdates[len(rawUpdates)-1], &lastUpdate); err != nil {
			if u.UnhandledErrFunc != nil {
				u.UnhandledErrFunc(err)
			} else {
				u.Logger.Error("failed to unmarshal last update", "error", err)
			}
			continue
		}

		v["offset"] = strconv.FormatInt(lastUpdate.UpdateId+1, 10)

		for _, updData := range rawUpdates {
			bData.updateChan <- updData
		}
	}
}

func (u *Updater) prepareDispatcher() (*Dispatcher, chan struct{}) {
	if d, ok := u.Dispatcher.(*Dispatcher); ok {
		return d, make(chan struct{})
	}
	return nil, nil
}

func (u *Updater) launchDispatcher(builtIn *Dispatcher, done chan struct{}, b *gotgbot.Bot, updates <-chan json.RawMessage) {
	if builtIn != nil {
		go func() {
			defer close(done)
			builtIn.Start(b, updates)
		}()
		return
	}
	// Preserve existing behaviour for custom UpdateDispatcher implementations, which may
	// rely on Stop() to unblock Start().
	d := u.Dispatcher
	go d.Start(b, updates)
}

func (u *Updater) markRunning(seq uint64) {
	u.stopMu.Lock()
	if !u.stopped || u.lastStoppedSeq < seq {
		u.stopped = false
	}
	u.stopMu.Unlock()
}

// Idle starts an infinite loop to avoid the program exiting while the background threads handle updates.
func (u *Updater) Idle() {
	u.stopMu.Lock()
	if u.stopped {
		u.stopMu.Unlock()
		return
	}
	if u.stopIdling == nil {
		u.stopIdling = make(chan struct{})
	}
	stopCh := u.stopIdling
	u.stopMu.Unlock()

	// Wait until some input is received from the idle channel, which will stop the idling.
	<-stopCh
}

// Stop stops the current updater and dispatcher instances.
// For direct *Dispatcher instances, Stop waits for closed bot update channels to drain before calling
// Dispatcher.Stop; custom UpdateDispatcher implementations (including wrappers) retain the existing
// stop order so Stop can unblock Start.
//
// When using long polling, Stop() will wait for the getUpdates call to return, which may cause a delay due to the
// request timeout.
func (u *Updater) Stop() error {
	u.stopCallMu.Lock()
	defer u.stopCallMu.Unlock()

	// Stop any running server without holding serverMu across blocking Shutdown/handler waits,
	// and remove registered bots under the same serverMu acquisition that observes a nil server
	// so StartWebhook cannot slip a new bot+server pair in between.
	var bots []botData
	var stopSeq uint64
	for {
		u.serverMu.Lock()
		srv := u.webhookServer
		if srv == nil {
			bots, stopSeq = u.botMapping.removeAllBots()
			u.serverMu.Unlock()
			break
		}
		u.serverMu.Unlock()

		if err := srv.Shutdown(context.Background()); err != nil {
			return fmt.Errorf("failed to shutdown server: %w", err)
		}
		u.serverMu.Lock()
		if u.webhookServer == srv {
			u.webhookServer = nil
			bots, stopSeq = u.botMapping.removeAllBots()
			u.serverMu.Unlock()
			break
		}
		u.serverMu.Unlock()
	}

	for _, bData := range bots {
		bData.stop()
	}

	// Wait for all built-in Dispatcher.Start loops (including any previously stopped via
	// StopBot or StopAllBots) to finish draining their closed update channels.
	dispatcherDone := u.botMapping.takeStoppedDispatchers()
	for _, done := range dispatcherDone {
		<-done
	}

	// Stop the dispatcher at most once per registration sequence so non-idempotent
	// custom dispatchers do not panic on repeated Stop() calls.
	u.stopMu.Lock()
	shouldStopDispatcher := !u.dispatcherStopped || u.lastStoppedSeq != stopSeq
	if shouldStopDispatcher {
		u.dispatcherStopped = true
		u.lastStoppedSeq = stopSeq
	}
	u.stopMu.Unlock()
	if shouldStopDispatcher {
		u.Dispatcher.Stop()
	}

	// Only stop idling if no new server or bot was registered after shutdown cleared them.
	u.serverMu.Lock()
	u.stopMu.Lock()
	if u.webhookServer == nil && u.botMapping.currentSeq() == stopSeq {
		u.stopped = true
		if u.stopIdling != nil {
			close(u.stopIdling)
			u.stopIdling = nil
		}
	}
	u.stopMu.Unlock()
	u.serverMu.Unlock()
	return nil
}

func (u *Updater) StopBot(token string) bool {
	bData, ok := u.botMapping.removeBot(token)
	if !ok {
		return false
	}

	bData.stop()
	return true
}

func (u *Updater) StopAllBots() {
	bots, _ := u.botMapping.removeAllBots()
	for _, bData := range bots {
		bData.stop()
	}
}

// StartWebhook starts the webhook server for a single bot instance.
// This does NOT set the webhook on telegram - this should be done by the caller.
// The opts parameter allows for specifying various webhook settings.
func (u *Updater) StartWebhook(b *gotgbot.Bot, urlPath string, opts WebhookOpts) error {
	u.serverMu.Lock()
	defer u.serverMu.Unlock()

	if u.webhookServer != nil {
		return ErrExpectedEmptyServer
	}

	if urlPath == "" {
		return fmt.Errorf("failed to add webhook: expected a non-empty url path: %w", ErrEmptyPath)
	}

	tls, err := parseWebhookTLS(opts)
	if err != nil {
		return err
	}

	var lc net.ListenConfig
	// TODO: Expose Listen context
	ln, err := lc.Listen(context.Background(), opts.GetListenNet(), opts.ListenAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s:%s: %w", opts.GetListenNet(), opts.ListenAddr, err)
	}

	if err := u.AddWebhook(b, urlPath, &AddWebhookOpts{SecretToken: opts.SecretToken}); err != nil {
		_ = ln.Close()
		return fmt.Errorf("failed to add webhook: %w", err)
	}

	u.serveWebhookLocked(ln, opts, tls)
	return nil
}

// AddWebhookOpts stores any optional parameters for the Updater.AddWebhook method.
type AddWebhookOpts struct {
	// The secret token to be used to validate webhook authenticity.
	SecretToken string
}

// AddWebhook prepares the webhook server to receive webhook updates for one bot, on a specific path.
func (u *Updater) AddWebhook(b *gotgbot.Bot, urlPath string, opts *AddWebhookOpts) error {
	// We expect webhooks to use unique URL paths; otherwise, we wouldnt be able to differentiate them from polling, or
	// from each other.
	if urlPath == "" {
		return fmt.Errorf("expected a non-empty url path: %w", ErrEmptyPath)
	}

	secretToken := ""
	if opts != nil {
		secretToken = opts.SecretToken
	}

	builtIn, dispatcherDone := u.prepareDispatcher()
	bData, err := u.botMapping.addWebhookBot(b, urlPath, secretToken, dispatcherDone)
	if err != nil {
		return fmt.Errorf("failed to add webhook for bot: %w", err)
	}

	// Webhook has been added; relevant dispatcher should also be started.
	u.markRunning(bData.addSeq)
	u.launchDispatcher(builtIn, dispatcherDone, b, bData.updateChan)
	return nil
}

// SetAllBotWebhooks sets all the webhooks for the bots that have been added to this updater via AddWebhook.
func (u *Updater) SetAllBotWebhooks(domain string, opts *gotgbot.SetWebhookOpts) error {
	for _, data := range u.botMapping.getBots() {
		if !data.isWebhook {
			continue
		}
		_, err := data.bot.SetWebhook(strings.Join([]string{strings.TrimSuffix(domain, "/"), data.urlPath}, "/"), opts)
		if err != nil {
			// Extract the botID, so we don't intentionally log the token
			botId, _, _ := strings.Cut(data.bot.Token, ":")
			return fmt.Errorf("failed to set webhook for %s: %w", botId, err)
		}
	}
	return nil
}

// GetHandlerFunc returns the http.HandlerFunc responsible for processing incoming webhook updates.
// It is provided to allow for an alternative to the StartServer method using a user-defined http server.
func (u *Updater) GetHandlerFunc(pathPrefix string) http.HandlerFunc {
	return u.botMapping.getHandlerFunc(u.Logger, u.UnhandledErrFunc, pathPrefix)
}

func parseWebhookTLS(opts WebhookOpts) (bool, error) {
	switch {
	case opts.CertFile == "" && opts.KeyFile == "":
		return false, nil
	case opts.CertFile != "" && opts.KeyFile != "":
		return true, nil
	default:
		return false, ErrMissingCertOrKeyFile
	}
}

// StartServer starts the webhook server for all the bots added via AddWebhook.
// It is recommended to call this BEFORE calling setWebhooks.
// The opts parameter allows for specifying TLS settings.
func (u *Updater) StartServer(opts WebhookOpts) error {
	tls, err := parseWebhookTLS(opts)
	if err != nil {
		return err
	}

	// Check this before listening, so a rejected call doesn't leave a listener open.
	u.serverMu.Lock()
	defer u.serverMu.Unlock()

	if u.webhookServer != nil {
		return ErrExpectedEmptyServer
	}

	var lc net.ListenConfig
	// TODO: Expose Listen context
	ln, err := lc.Listen(context.Background(), opts.GetListenNet(), opts.ListenAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s:%s: %w", opts.GetListenNet(), opts.ListenAddr, err)
	}

	u.serveWebhookLocked(ln, opts, tls)
	return nil
}

func (u *Updater) serveWebhookLocked(ln net.Listener, opts WebhookOpts, tls bool) {
	srv := &http.Server{
		Handler:           u.GetHandlerFunc("/"),
		ReadTimeout:       opts.ReadTimeout,
		ReadHeaderTimeout: opts.ReadHeaderTimeout,
	}
	u.webhookServer = srv
	u.stopMu.Lock()
	u.stopped = false
	u.stopMu.Unlock()

	go func() {
		var serveErr error
		if tls {
			serveErr = srv.ServeTLS(ln, opts.CertFile, opts.KeyFile)
		} else {
			serveErr = srv.Serve(ln)
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			panic("http server failed: " + serveErr.Error())
		}
	}()
}
