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
		origBdata, err = bm.addPollingBot(b, nil, nil)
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
		_, err := bm.addPollingBot(b, nil, nil)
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
	}, nil)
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

func Test_botMapping_stoppedDispatchersCompactsClosed(t *testing.T) {
	bm := botMapping{}
	openDone := make(chan struct{})
	if _, err := bm.addPollingBot(&gotgbot.Bot{Token: "OPEN", BotClient: &gotgbot.BaseBotClient{}}, nil, openDone); err != nil {
		t.Fatalf("addPollingBot(open): %v", err)
	}
	bm.removeBot("OPEN")

	for range 100 {
		done := make(chan struct{})
		if _, err := bm.addPollingBot(&gotgbot.Bot{Token: "CLOSED", BotClient: &gotgbot.BaseBotClient{}}, nil, done); err != nil {
			t.Fatalf("addPollingBot(closed): %v", err)
		}
		bm.removeBot("CLOSED")
		close(done)
	}

	remaining := bm.takeStoppedDispatchers()
	if len(remaining) > 2 {
		t.Fatalf("retained %d entries after 100 cycles, want <= 2", len(remaining))
	}
	found := false
	for _, ch := range remaining {
		if ch == openDone {
			found = true
		}
	}
	if !found {
		t.Fatal("open dispatcherDone channel was prematurely dropped")
	}
}
