package ext

import (
	"testing"

	"github.com/PaulSonOfLars/gotgbot/v2"
)

func Test_botMapping(t *testing.T) {
	bm := botMapping{}
	b := &gotgbot.Bot{
		User:      gotgbot.User{},
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	var origBdata *botData
	t.Run("addBot", func(t *testing.T) {
		// check that bots can be added fine
		var err error
		origBdata, err = bm.addPollingBot(b, nil, nil, 0)
		if err != nil {
			t.Errorf("expected to be able to add a new bot fine: %s", err.Error())
			t.FailNow()
		}
		if len(bm.getBots()) != 1 {
			t.Errorf("expected 1 bot, got %d", len(bm.getBots()))
			t.FailNow()
		}
	})

	t.Run("doubleAdd", func(t *testing.T) {
		// Adding the same bot twice should fail
		_, err := bm.addPollingBot(b, nil, nil, 0)
		if err == nil {
			t.Errorf("adding the same bot twice should throw an error")
			t.FailNow()
		}
		if len(bm.getBots()) != 1 {
			t.Errorf("expected only haveing 1 bot when adding a duplicate, but got %d", len(bm.getBots()))
			t.FailNow()
		}
	})

	t.Run("getBot", func(t *testing.T) {
		// check that bot data is correct
		bdata, ok := bm.getBot(b.Token)
		if !ok {
			t.Errorf("failed to get bot with token %s", b.Token)
			t.FailNow()
		}
		if bdata.stopUpdates != origBdata.stopUpdates {
			t.Errorf("stopUpdates channel was not the same")
			t.FailNow()
		}
		if bdata.updateChan != origBdata.updateChan {
			t.Errorf("update channel was not the same")
			t.FailNow()
		}
	})

	t.Run("removeBot", func(t *testing.T) {
		// check that bot cant be removed
		_, ok := bm.removeBot(b.Token)
		if !ok {
			t.Errorf("failed to remove bot with token %s", b.Token)
			t.FailNow()
		}

		_, ok = bm.getBot(b.Token)
		if ok {
			t.Errorf("bot with token %s should be gone", b.Token)
			t.FailNow()
		}
	})

}

func Test_botData_isUpdateChannelStopped(t *testing.T) {
	bm := botMapping{}
	b := &gotgbot.Bot{
		User:      gotgbot.User{},
		Token:     "SOME_TOKEN",
		BotClient: &gotgbot.BaseBotClient{},
	}

	ctxCancelled := false
	bData, err := bm.addPollingBot(b, func() {
		ctxCancelled = true
	}, nil, 0)
	if err != nil {
		t.Errorf("bot with token %s should not have failed to be added", b.Token)
		return
	}
	if bData.shouldStopUpdates() {
		t.Errorf("bot with token %s should not be stopped yet", b.Token)
		return
	}

	bData.stop()
	if !bData.shouldStopUpdates() {
		t.Errorf("bot with token %s should be stopped", b.Token)
		return
	}
	if !ctxCancelled {
		t.Errorf("bot with token %s should have a cancelled context ", b.Token)
	}
}

func Test_botMapping_rootWebhookAndPollingCoexistence(t *testing.T) {
	bm := botMapping{}
	webhookBot1 := &gotgbot.Bot{Token: "WEBHOOK_1", BotClient: &gotgbot.BaseBotClient{}}
	webhookBot2 := &gotgbot.Bot{Token: "WEBHOOK_2", BotClient: &gotgbot.BaseBotClient{}}
	pollingBot := &gotgbot.Bot{Token: "POLLING_1", BotClient: &gotgbot.BaseBotClient{}}

	if _, err := bm.addWebhookBot(webhookBot1, "/", "", nil); err != nil {
		t.Fatalf("addWebhookBot root: %v", err)
	}
	if _, err := bm.addWebhookBot(webhookBot2, "/", "", nil); err != ErrBotUrlPathAlreadyExists {
		t.Fatalf("duplicate root webhook err = %v, want %v", err, ErrBotUrlPathAlreadyExists)
	}
	if _, err := bm.addPollingBot(pollingBot, nil, nil, 0); err != nil {
		t.Fatalf("addPollingBot: %v", err)
	}

	// Removing a polling bot must not remove the root "/" webhook route.
	if _, ok := bm.removeBot(pollingBot.Token); !ok {
		t.Fatal("removeBot(pollingBot) = false, want true")
	}

	bData, ok := bm.acquireBotFromURL("")
	if !ok {
		t.Fatal("acquireBotFromURL(\"\") = false after polling bot removal, want true")
	}
	bData.updateWriterControl.Done()
	if bData.bot.Token != webhookBot1.Token {
		t.Fatalf("acquired token = %q, want %q", bData.bot.Token, webhookBot1.Token)
	}
}

func Test_botMapping_stoppedDispatchersCompactsClosed(t *testing.T) {
	bm := botMapping{}
	openDone := make(chan struct{})
	openBot := &gotgbot.Bot{Token: "OPEN", BotClient: &gotgbot.BaseBotClient{}}
	if _, err := bm.addPollingBot(openBot, nil, openDone, 0); err != nil {
		t.Fatalf("addPollingBot(open): %v", err)
	}
	if _, ok := bm.removeBot(openBot.Token); !ok {
		t.Fatal("removeBot(open) = false")
	}

	for i := range 100 {
		done := make(chan struct{})
		b := &gotgbot.Bot{Token: "CLOSED", BotClient: &gotgbot.BaseBotClient{}}
		if _, err := bm.addPollingBot(b, nil, done, 0); err != nil {
			t.Fatalf("iter %d: addPollingBot: %v", i, err)
		}
		if _, ok := bm.removeBot(b.Token); !ok {
			t.Fatalf("iter %d: removeBot = false", i)
		}
		close(done)
	}

	// Only openDone and at most the most recently removed channel (closed after removeBot) remain.
	remaining := bm.takeStoppedDispatchers()
	if len(remaining) > 2 {
		t.Fatalf("stoppedDispatchers retained %d entries after 100 cycles, want <= 2", len(remaining))
	}
	foundOpen := false
	for _, ch := range remaining {
		if ch == openDone {
			foundOpen = true
		}
	}
	if !foundOpen {
		t.Fatal("open dispatcherDone channel was prematurely dropped during compaction")
	}
}
