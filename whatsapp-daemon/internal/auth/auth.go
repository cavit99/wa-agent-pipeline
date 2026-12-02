package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/mdp/qrterminal/v3"
	"go.mau.fi/whatsmeow"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	waWeb "go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/health"
	"openclaw/whatsapp-daemon/internal/listener"
	"openclaw/whatsapp-daemon/internal/writer"
)

type Options struct {
	AuthDB      string
	Account     string
	PairOnStart bool
	OnPairQR    func(string, time.Duration) error
	Config      *config.Manager
	Handler     *listener.Handler
	Health      *health.Status
	Log         *health.Logger

	ServeReady func(context.Context, ServeState) (io.Closer, error)
}

type ServeState struct {
	Client            *whatsmeow.Client
	OnDemandProcessed <-chan HistorySyncResult
}

func Pair(ctx context.Context, opts Options) error {
	bundle, err := openClient(ctx, opts)
	if err != nil {
		return err
	}
	defer bundle.Container.Close()
	if bundle.Client.Store.ID != nil {
		fmt.Fprintln(os.Stdout, "WhatsApp device is already paired.")
		if opts.Log != nil {
			opts.Log.Printf("pair_skipped already_paired=true jid=%s", bundle.Client.Store.ID)
		}
		return nil
	}

	pairCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	// settled fires when the post-pair handshake (app-state sync) is far
	// enough along that WhatsApp's server considers the device live.
	// Disconnecting before that point causes the server to roll back the
	// device registration ("linking failed" / "device_removed" on phone).
	settled := make(chan struct{}, 1)
	handlerID := bundle.Client.AddEventHandler(func(raw any) {
		switch raw.(type) {
		case *events.AppStateSyncComplete:
			select {
			case settled <- struct{}{}:
			default:
			}
		}
	})
	defer bundle.Client.RemoveEventHandler(handlerID)

	qrChan, err := bundle.Client.GetQRChannel(pairCtx)
	if err != nil {
		return err
	}
	if err := bundle.Client.ConnectContext(pairCtx); err != nil {
		return err
	}
	defer bundle.Client.Disconnect()

	for {
		select {
		case <-pairCtx.Done():
			return fmt.Errorf("pairing timed out: %w", pairCtx.Err())
		case qr, ok := <-qrChan:
			if !ok {
				return fmt.Errorf("pairing QR channel closed before success")
			}
			switch qr.Event {
			case whatsmeow.QRChannelEventCode:
				fmt.Fprintf(os.Stdout, "\nScan this QR code with WhatsApp. It expires in %s.\n\n", qr.Timeout.Round(time.Second))
				qrterminal.GenerateHalfBlock(qr.Code, qrterminal.L, os.Stdout)
			case whatsmeow.QRChannelEventError:
				return fmt.Errorf("pairing failed: %w", qr.Error)
			case whatsmeow.QRChannelSuccess.Event:
				fmt.Fprintln(os.Stdout, "Pair acknowledged. Waiting for post-pair sync to complete (do NOT close WhatsApp on your phone yet)...")
				if opts.Log != nil {
					opts.Log.Printf("pair_acknowledged")
				}
				// Keep the websocket alive long enough for the post-pair
				// handshake. Exit early on AppStateSyncComplete (the
				// happy path), or fall through to a 90s ceiling if no
				// such event arrives — 90s is empirically long enough
				// for WhatsApp to commit the device registration.
				settleCtx, cancelSettle := context.WithTimeout(pairCtx, 90*time.Second)
				select {
				case <-settled:
					cancelSettle()
					fmt.Fprintln(os.Stdout, "WhatsApp pairing succeeded; device is live.")
					if opts.Log != nil {
						opts.Log.Printf("pair_settled reason=app_state_sync_complete")
					}
				case <-settleCtx.Done():
					cancelSettle()
					fmt.Fprintln(os.Stdout, "WhatsApp pairing succeeded; settle window elapsed without explicit sync event (device should still be registered).")
					if opts.Log != nil {
						opts.Log.Printf("pair_settled reason=timeout duration_s=90")
					}
				}
				return nil
			default:
				return fmt.Errorf("pairing ended with event %q", qr.Event)
			}
		}
	}
}

func Serve(ctx context.Context, opts Options) error {
	if opts.Handler == nil {
		return fmt.Errorf("missing listener handler")
	}
	bundle, err := openClient(ctx, opts)
	if err != nil {
		return err
	}
	defer bundle.Container.Close()
	unpaired := bundle.Client.Store.ID == nil
	if unpaired && !opts.PairOnStart {
		return fmt.Errorf("WhatsApp is not paired")
	}
	if opts.Health != nil {
		opts.Health.SetConnected(false)
		_ = opts.Health.Write()
	}

	serveCtx, cancel := context.WithCancel(ctx)
	mediaStore, ok := opts.Handler.Store.(durableMediaStore)
	if !ok {
		cancel()
		return fmt.Errorf("durable media store required")
	}
	mediaWake := make(chan struct{}, 1)
	previousCommitted := opts.Handler.OnCommitted
	opts.Handler.OnCommitted = func(chat string) {
		if previousCommitted != nil {
			previousCommitted(chat)
		}
		select {
		case mediaWake <- struct{}{}:
		default:
		}
	}
	if opts.Health != nil {
		opts.Health.SetQueueDepth(0)
	}
	fatal := make(chan error, 1)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		if err := runMedia(serveCtx, bundle.Client, opts, mediaStore, mediaWake); err != nil && serveCtx.Err() == nil {
			select {
			case fatal <- err:
			default:
			}
		}
	}()

	connected := make(chan struct{}, 1)
	onDemandProcessed := make(chan HistorySyncResult, 8)
	var historySyncs sync.WaitGroup
	var historySyncMu sync.Mutex
	historySyncClosed := false
	handlerID := bundle.Client.AddEventHandlerWithSuccessStatus(func(raw any) bool {
		if handleConnectionEvent(opts, raw, connected, fatal) {
			return true
		}
		switch evt := raw.(type) {
		case *events.Message:
			return persistLiveMessage(serveCtx, bundle.Client, opts, evt, fatal)
		case *events.PairSuccess:
			if opts.Log != nil {
				opts.Log.Printf("pair_success_event jid=%s lid=%s platform=%q", evt.ID, evt.LID, evt.Platform)
			}
		case *events.HistorySync:
			if opts.Account != "" {
				return persistScopedHistory(serveCtx, bundle.Client, opts, evt, fatal)
			}
			if opts.Log != nil {
				opts.Log.Printf("history_sync_received sync_type=%s conversations=%d", historySyncType(evt), historySyncConversationCount(evt))
			}
			historySyncMu.Lock()
			if historySyncClosed {
				historySyncMu.Unlock()
				return true
			}
			historySyncs.Add(1)
			historySyncMu.Unlock()
			go func() {
				defer historySyncs.Done()
				stats := handleHistorySync(serveCtx, bundle.Client, opts, evt)
				if opts.Log != nil {
					opts.Log.Printf(
						"history_sync_processed sync_type=%s conversations=%d allowed_conversations=%d messages=%d dispatched=%d rows_inserted=%d rows_updated=%d media_hydrated=%d skipped_conversations=%d skipped_messages=%d parse_errors=%d",
						stats.SyncType, stats.Conversations, stats.AllowedConversations, stats.Messages, stats.Dispatched,
						stats.RowsInserted, stats.RowsUpdated, stats.MediaHydrated, stats.SkippedConversations, stats.SkippedMessages, stats.ParseErrors,
					)
				}
				if isOnDemandHistorySync(evt) {
					result := HistorySyncResult{Event: evt, Stats: stats, ProcessedAt: time.Now()}
					select {
					case onDemandProcessed <- result:
					default:
						if opts.Log != nil {
							opts.Log.Printf("history_sync_on_demand_result_dropped reason=channel_full")
						}
					}
				}
			}()
		}
		return true
	})
	defer func() {
		bundle.Client.RemoveEventHandler(handlerID)
		bundle.Client.Disconnect()
		historySyncMu.Lock()
		historySyncClosed = true
		historySyncMu.Unlock()
		cancel()
		historySyncs.Wait()
		close(onDemandProcessed)
		<-workerDone
	}()

	if unpaired {
		if err := pairInPlace(serveCtx, bundle.Client, fatal, opts.OnPairQR); err != nil {
			return err
		}
	} else if err := bundle.Client.ConnectContext(serveCtx); err != nil {
		return err
	}
	if err := waitForClientReady(ctx, bundle.Client, connected, 30*time.Second); err != nil {
		return err
	}
	if opts.ServeReady != nil {
		readyCloser, err := opts.ServeReady(serveCtx, ServeState{
			Client:            bundle.Client,
			OnDemandProcessed: onDemandProcessed,
		})
		if err != nil {
			return err
		}
		if readyCloser != nil {
			defer readyCloser.Close()
		}
	}
	if opts.Log != nil {
		opts.Log.Printf("serve_started jid=%s", bundle.Client.Store.ID)
	}

	select {
	case <-ctx.Done():
		return nil
	case err := <-fatal:
		return err
	}
}

// Returning false prevents the provider from acknowledging a failed local
// commit. A reconnect may then redeliver; the canonical write is idempotent.
func persistLiveMessage(ctx context.Context, client *whatsmeow.Client, opts Options, evt *events.Message, fatal chan<- error) bool {
	out := handleMessageFrom(ctx, client, opts, evt, messageSourceLive)
	if out.Err == nil {
		return true
	}
	if ctx.Err() == nil {
		select {
		case fatal <- fmt.Errorf("persist live message: %w", out.Err):
		default:
		}
	}
	return false
}

type clientBundle struct {
	Client    *whatsmeow.Client
	Container *sqlstore.Container
}

func openClient(ctx context.Context, opts Options) (*clientBundle, error) {
	if strings.TrimSpace(opts.AuthDB) == "" {
		return nil, fmt.Errorf("missing auth db path")
	}
	authDB, err := filepath.Abs(opts.AuthDB)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(authDB), 0o700); err != nil {
		return nil, err
	}
	container, err := sqlstore.New(ctx, "sqlite3", sqliteDSN(authDB), whatsmeowLogger{base: opts.Log, module: "whatsmeow"})
	if err != nil {
		return nil, err
	}
	devices, err := container.GetAllDevices(ctx)
	if err != nil {
		_ = container.Close()
		return nil, err
	}
	if opts.Account != "" && (len(devices) > 1 || len(devices) == 1 && !matchesAccount(devices[0].ID, opts.Account)) {
		container.Close()
		return nil, fmt.Errorf("auth store does not belong to the expected WhatsApp account")
	}
	device := container.NewDevice()
	if len(devices) > 0 {
		device = devices[0]
	}
	client := whatsmeow.NewClient(device, whatsmeowLogger{base: opts.Log, module: "whatsmeow"})
	if opts.Account != "" {
		client.PrePairCallback = func(jid types.JID, _, _ string) bool { return matchesAccount(&jid, opts.Account) }
	}
	return &clientBundle{Client: client, Container: container}, nil
}

func sqliteDSN(path string) string {
	return "file:" + path + "?_foreign_keys=on&_busy_timeout=5000"
}

func handleConnectionEvent(opts Options, raw any, connected chan<- struct{}, fatal chan<- error) bool {
	switch evt := raw.(type) {
	case *events.Connected:
		setConnection(opts, true, true, "connected")
		select {
		case connected <- struct{}{}:
		default:
		}
		return true
	case *events.Disconnected:
		setConnection(opts, false, false, "disconnected")
		return true
	case *events.LoggedOut:
		setConnection(opts, false, false, "logged_out")
		select {
		case fatal <- fmt.Errorf("WhatsApp logged out: %s", evt.Reason.String()):
		default:
		}
		return true
	case *events.StreamReplaced:
		setConnection(opts, false, false, "stream_replaced")
		select {
		case fatal <- fmt.Errorf("WhatsApp stream replaced by another client"):
		default:
		}
		return true
	default:
		if evt, ok := raw.(events.PermanentDisconnect); ok {
			setConnection(opts, false, false, "permanent_disconnect")
			select {
			case fatal <- fmt.Errorf("WhatsApp permanent disconnect: %s", evt.PermanentDisconnectDescription()):
			default:
			}
			return true
		}
		return false
	}
}

func setConnected(opts Options, connected bool, state string) {
	setConnection(opts, connected, connected, state)
}

func setConnection(opts Options, connected, loggedIn bool, state string) {
	if opts.Health != nil {
		opts.Health.SetConnection(connected, loggedIn)
		_ = opts.Health.Write()
	}
	health.LogConnection(opts.Log, state)
}

func waitForClientReady(ctx context.Context, client *whatsmeow.Client, connected <-chan struct{}, timeout time.Duration) error {
	if client == nil {
		return fmt.Errorf("nil whatsmeow client")
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if client.IsConnected() && client.IsLoggedIn() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-connected:
		case <-ticker.C:
		case <-timer.C:
			return fmt.Errorf("timed out waiting %s for WhatsApp serve readiness (connected=%t logged_in=%t)", timeout.Round(time.Millisecond), client.IsConnected(), client.IsLoggedIn())
		}
	}
}

func isOnDemandHistorySync(evt *events.HistorySync) bool {
	return evt != nil &&
		evt.Data != nil &&
		evt.Data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND
}

type historySyncStats struct {
	WriteFailures        int
	Interrupted          bool
	SyncType             string
	Conversations        int
	AllowedConversations int
	Messages             int
	Dispatched           int
	RowsInserted         int
	RowsUpdated          int
	MediaHydrated        int
	SkippedConversations int
	SkippedMessages      int
	ParseErrors          int
}

type HistorySyncStats = historySyncStats

type HistorySyncResult struct {
	Event       *events.HistorySync
	Stats       HistorySyncStats
	ProcessedAt time.Time
}

func HandleHistorySync(ctx context.Context, client *whatsmeow.Client, opts Options, evt *events.HistorySync) HistorySyncStats {
	return handleHistorySync(ctx, client, opts, evt)
}

func handleHistorySync(ctx context.Context, client *whatsmeow.Client, opts Options, evt *events.HistorySync) historySyncStats {
	stats := historySyncStats{SyncType: historySyncType(evt)}
	if evt == nil || evt.Data == nil {
		return stats
	}
	conversations := evt.Data.GetConversations()
	stats.Conversations = len(conversations)
	if len(conversations) == 0 {
		return stats
	}
	cfg := historySyncConfig(opts)
	if cfg == nil {
		stats.SkippedConversations = len(conversations)
		for _, conv := range conversations {
			stats.SkippedMessages += len(historySyncMessages(conv))
		}
		return stats
	}
	for _, conv := range conversations {
		if err := ctx.Err(); err != nil {
			stats.Interrupted = true
			return stats
		}
		if conv == nil {
			stats.SkippedConversations++
			continue
		}
		chatJID, ok := parseHistorySyncChatJID(conv, opts)
		if !ok {
			stats.SkippedConversations++
			stats.SkippedMessages += len(conv.GetMessages())
			continue
		}
		if !cfg.IsAllowed(chatJID.String()) {
			stats.SkippedConversations++
			stats.SkippedMessages += len(conv.GetMessages())
			continue
		}
		stats.AllowedConversations++
		for _, histMsg := range conv.GetMessages() {
			if err := ctx.Err(); err != nil {
				stats.Interrupted = true
				return stats
			}
			stats.Messages++
			webMsg := historySyncWebMessage(histMsg)
			if !validHistorySyncWebMessage(webMsg) {
				stats.SkippedMessages++
				continue
			}
			msg, err := parseHistorySyncMessage(client, chatJID, webMsg)
			if err != nil {
				stats.ParseErrors++
				if opts.Log != nil {
					opts.Log.Printf("history_sync_parse_failed chat_jid=%s msg_id=%s error=%q", chatJID.String(), webMsg.GetKey().GetID(), err.Error())
				}
				continue
			}
			if msg == nil {
				stats.SkippedMessages++
				continue
			}
			outcome := handleMessageFrom(ctx, client, opts, msg, messageSourceHistorySync)
			stats.Dispatched++
			if outcome.Err != nil {
				stats.WriteFailures++
				if opts.Account != "" {
					return stats
				}
			}
			if outcome.Result.Inserted {
				stats.RowsInserted++
			}
			if outcome.Result.Updated {
				stats.RowsUpdated++
			}
			if outcome.Result.MediaPath != "" {
				stats.MediaHydrated++
			}
		}
	}
	return stats
}

func historySyncConfig(opts Options) *config.Manager {
	if opts.Config != nil {
		return opts.Config
	}
	if opts.Handler != nil {
		return opts.Handler.Config
	}
	return nil
}

func historySyncType(evt *events.HistorySync) string {
	if evt == nil || evt.Data == nil {
		return "unknown"
	}
	return evt.Data.GetSyncType().String()
}

func historySyncConversationCount(evt *events.HistorySync) int {
	if evt == nil || evt.Data == nil {
		return 0
	}
	return len(evt.Data.GetConversations())
}

func historySyncMessages(conv *waHistorySync.Conversation) []*waHistorySync.HistorySyncMsg {
	if conv == nil {
		return nil
	}
	return conv.GetMessages()
}

func historySyncWebMessage(histMsg *waHistorySync.HistorySyncMsg) *waWeb.WebMessageInfo {
	if histMsg == nil {
		return nil
	}
	return histMsg.GetMessage()
}

func parseHistorySyncMessage(client *whatsmeow.Client, chatJID types.JID, webMsg *waWeb.WebMessageInfo) (msg *events.Message, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic parsing history sync message: %v", recovered)
			msg = nil
		}
	}()
	if client == nil {
		return nil, fmt.Errorf("nil whatsmeow client")
	}
	return client.ParseWebMessage(chatJID, webMsg)
}

func parseHistorySyncChatJID(conv *waHistorySync.Conversation, opts Options) (types.JID, bool) {
	raw := strings.TrimSpace(conv.GetID())
	if raw == "" {
		return types.EmptyJID, false
	}
	chatJID, err := types.ParseJID(raw)
	if err != nil {
		if opts.Log != nil {
			opts.Log.Printf("history_sync_bad_chat_jid chat_jid=%q error=%q", raw, err.Error())
		}
		return types.EmptyJID, false
	}
	return chatJID, true
}

func validHistorySyncWebMessage(webMsg *waWeb.WebMessageInfo) bool {
	return webMsg != nil &&
		webMsg.GetKey() != nil &&
		webMsg.GetKey().GetID() != "" &&
		webMsg.GetMessage() != nil &&
		webMsg.GetMessageTimestamp() != 0
}

type messageSource int

const (
	messageSourceLive messageSource = iota
	messageSourceHistorySync
)

func (s messageSource) String() string {
	switch s {
	case messageSourceHistorySync:
		return "history_sync"
	default:
		return "live"
	}
}

type messageHandleOutcome struct {
	Accepted bool
	Result   writer.Result
	Err      error
}

func handleMessage(ctx context.Context, client *whatsmeow.Client, opts Options, msg *events.Message) {
	handleMessageFrom(ctx, client, opts, msg, messageSourceLive)
}

func handleMessageFrom(ctx context.Context, client *whatsmeow.Client, opts Options, msg *events.Message, source messageSource) messageHandleOutcome {
	if opts.Account != "" {
		if !opts.Config.IsAllowed(msg.Info.Chat.String()) {
			return messageHandleOutcome{}
		}
		if client == nil || !matchesAccount(client.Store.ID, opts.Account) {
			return messageHandleOutcome{Err: fmt.Errorf("received an event before validating the linked account")}
		}
		if msg.Info.Timestamp.IsZero() || msg.Info.ID == "" {
			return messageHandleOutcome{Err: fmt.Errorf("received a message without its provider identity or timestamp")}
		}
	}
	ev, media := normalizeMessage(msg)
	if opts.Account != "" {
		markScopedContent(&ev, &media, msg)
	}
	policyEv, group, ok := opts.Handler.ApplyPolicy(ev)
	if !ok {
		return messageHandleOutcome{}
	}
	if group.CopyMedia && media != nil {
		request, err := downloadRequest(media)
		if err != nil {
			return messageHandleOutcome{Accepted: true, Err: err}
		}
		policyEv.MediaRequest = request
		policyEv.MediaDigest = media.GetFileSHA256()
		policyEv.MediaHydrationStatus = "pending"
	}
	accepted, res, err := opts.Handler.HandleResult(ctx, policyEv)
	if err != nil && opts.Log != nil {
		opts.Log.Printf("message_handle_failed chat_jid=%s msg_id=%s error=%q", ev.ChatJID, ev.MsgID, err.Error())
	}
	return messageHandleOutcome{Accepted: accepted, Result: res, Err: err}
}

func isExpiredMediaDownload(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
}

// Retain download credentials only; excluded captions and quoted text must not
// bypass ingestion policy through the durable request payload.
func downloadRequest(media whatsmeow.DownloadableMessage) ([]byte, error) {
	original, ok := media.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("unsupported durable media")
	}
	clean := original.ProtoReflect().New()
	allowed := map[string]bool{"URL": true, "directPath": true, "mediaKey": true, "fileSHA256": true, "fileEncSHA256": true, "fileLength": true, "mediaKeyTimestamp": true, "mimetype": true}
	original.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if allowed[string(field.Name())] {
			clean.Set(field, value)
		}
		return true
	})
	request := &waE2E.Message{}
	switch value := clean.Interface().(type) {
	case *waE2E.ImageMessage:
		request.ImageMessage = value
	case *waE2E.DocumentMessage:
		request.DocumentMessage = value
	case *waE2E.VideoMessage:
		request.VideoMessage = value
	case *waE2E.AudioMessage:
		request.AudioMessage = value
	default:
		return nil, fmt.Errorf("unsupported durable media type")
	}
	return proto.Marshal(request)
}

func normalizeMessage(evt *events.Message) (writer.Event, whatsmeow.DownloadableMessage) {
	info := evt.Info
	ev := writer.Event{
		ChatJID:    info.Chat.String(),
		MsgID:      string(info.ID),
		SenderJID:  info.Sender.String(),
		SenderName: info.PushName,
		Timestamp:  info.Timestamp.Unix(),
		FromMe:     info.IsFromMe,
		RawType:    0,
	}
	if ev.Timestamp == 0 {
		ev.Timestamp = time.Now().Unix()
	}
	msg := evt.Message
	if msg == nil {
		ev.MessageType = fallbackMessageType(info.Type)
		return ev, nil
	}
	// The stored types also serve Intake. Keep their existing representation
	// when a provider reaction has no wire type or a voice note is stored as audio.
	ev.NoiseOnly = msg.GetReactionMessage() != nil || msg.GetEncReactionMessage() != nil || msg.GetAudioMessage().GetPTT()
	ev.ProviderContext = providerContext(msg)
	ev.ProviderContext.SenderJIDs = []string{info.Sender.String()}
	if !info.SenderAlt.IsEmpty() {
		ev.ProviderContext.SenderJIDs = append(ev.ProviderContext.SenderJIDs, info.SenderAlt.String())
	}

	ev.Text = firstText(msg.GetConversation())
	if ext := msg.GetExtendedTextMessage(); ext != nil {
		ev.Text = firstText(ev.Text, ext.GetText())
		ev.MessageType = "text"
	}

	if poll := pollCreation(msg); poll != nil {
		ev.MessageType = "poll"
		ev.Text = pollText(poll)
		return ev, nil
	}
	if msg.GetPollUpdateMessage() != nil {
		ev.MessageType = "poll_vote"
		return ev, nil
	}

	switch {
	case msg.GetImageMessage() != nil:
		img := msg.GetImageMessage()
		ev.Text = firstText(img.GetCaption(), ev.Text)
		setMedia(&ev, "image", img.GetMimetype(), "", img.GetURL(), img.GetFileLength())
		return ev, img
	case msg.GetDocumentMessage() != nil:
		doc := msg.GetDocumentMessage()
		ev.Text = firstText(doc.GetCaption(), ev.Text)
		setMedia(&ev, "document", doc.GetMimetype(), firstText(doc.GetFileName(), doc.GetTitle()), doc.GetURL(), doc.GetFileLength())
		return ev, doc
	case msg.GetVideoMessage() != nil:
		video := msg.GetVideoMessage()
		ev.Text = firstText(video.GetCaption(), ev.Text)
		setMedia(&ev, "video", video.GetMimetype(), "", video.GetURL(), video.GetFileLength())
		return ev, video
	case msg.GetAudioMessage() != nil:
		audio := msg.GetAudioMessage()
		setMedia(&ev, "audio", audio.GetMimetype(), "", audio.GetURL(), audio.GetFileLength())
		return ev, audio
	case msg.GetPtvMessage() != nil:
		video := msg.GetPtvMessage()
		ev.Text = firstText(video.GetCaption(), ev.Text)
		setMedia(&ev, "video", video.GetMimetype(), "", video.GetURL(), video.GetFileLength())
		return ev, video
	case msg.GetStickerMessage() != nil:
		sticker := msg.GetStickerMessage()
		setMedia(&ev, "sticker", sticker.GetMimetype(), "", sticker.GetURL(), sticker.GetFileLength())
		return ev, nil
	case ev.MessageType == "":
		ev.MessageType = fallbackMessageType(info.Type)
	}
	return ev, nil
}

func providerContext(msg *waE2E.Message) *writer.ProviderContext {
	result := &writer.ProviderContext{MentionedJIDs: []string{}}
	// Inspect top-level context only. Mentions inside a quoted message are not
	// mentions in this message, and quote media credentials are never retained.
	msg.ProtoReflect().Range(func(_ protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if !value.IsValid() {
			return true
		}
		message, ok := value.Interface().(protoreflect.Message)
		if !ok {
			return true
		}
		contextual, ok := message.Interface().(interface{ GetContextInfo() *waE2E.ContextInfo })
		if !ok {
			return true
		}
		info := contextual.GetContextInfo()
		if info == nil {
			return true
		}
		result.MentionedJIDs = append(result.MentionedJIDs, info.GetMentionedJID()...)
		if info.GetStanzaID() != "" {
			result.ReplyToID, result.ReplyToSender = info.GetStanzaID(), info.GetParticipant()
			if quoted := info.GetQuotedMessage(); quoted != nil {
				result.QuotedText = firstText(quoted.GetConversation(), quoted.GetExtendedTextMessage().GetText(),
					quoted.GetImageMessage().GetCaption(), quoted.GetVideoMessage().GetCaption(), quoted.GetDocumentMessage().GetCaption())
				switch {
				case quoted.GetImageMessage() != nil:
					result.QuotedType = "image"
				case quoted.GetDocumentMessage() != nil:
					result.QuotedType = "document"
				case quoted.GetVideoMessage() != nil:
					result.QuotedType = "video"
				case quoted.GetAudioMessage() != nil:
					result.QuotedType = "audio"
				default:
					result.QuotedType = "text"
				}
			}
		}
		return true
	})
	return result
}

func pollCreation(msg *waE2E.Message) *waE2E.PollCreationMessage {
	if msg == nil {
		return nil
	}
	for _, poll := range []*waE2E.PollCreationMessage{
		msg.GetPollCreationMessage(), msg.GetPollCreationMessageV2(), msg.GetPollCreationMessageV3(),
		msg.GetPollCreationMessageV5(), msg.GetPollCreationMessageV6(),
	} {
		if poll != nil {
			return poll
		}
	}
	if nested := msg.GetPollCreationMessageV4().GetMessage(); nested != nil {
		return pollCreation(nested)
	}
	return nil
}

func pollText(poll *waE2E.PollCreationMessage) string {
	lines := []string{"Poll: " + strings.TrimSpace(poll.GetName())}
	for _, option := range poll.GetOptions() {
		if name := strings.TrimSpace(option.GetOptionName()); name != "" {
			lines = append(lines, "- "+name)
		}
	}
	return strings.Join(lines, "\n")
}

func setMedia(ev *writer.Event, kind, mimeType, title, url string, size uint64) {
	ev.MessageType = kind
	ev.MediaType = kind
	ev.MediaTitle = title
	ev.MediaURL = url
	ev.MediaSize = uint64ToInt64(size)
	ev.MediaExt = mediaExt(mimeType, title)
}

func firstText(values ...string) string {
	for _, value := range values {
		if text := strings.TrimSpace(value); text != "" {
			return text
		}
	}
	return ""
}

func fallbackMessageType(infoType string) string {
	infoType = strings.TrimSpace(strings.ToLower(infoType))
	if infoType == "" {
		return "unknown"
	}
	return infoType
}

func uint64ToInt64(v uint64) int64 {
	const maxInt64 = uint64(^uint64(0) >> 1)
	if v > maxInt64 {
		return int64(maxInt64)
	}
	return int64(v)
}

func mediaExt(mimeType, title string) string {
	if ext := filepath.Ext(title); ext != "" && len(ext) <= 12 {
		return ext
	}
	base := strings.ToLower(strings.TrimSpace(strings.Split(mimeType, ";")[0]))
	switch base {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "video/mp4":
		return ".mp4"
	case "audio/ogg":
		return ".ogg"
	case "audio/mpeg":
		return ".mp3"
	case "application/pdf":
		return ".pdf"
	}
	if exts, err := mime.ExtensionsByType(base); err == nil && len(exts) > 0 && len(exts[0]) <= 12 {
		return exts[0]
	}
	return ""
}

type whatsmeowLogger struct {
	base   *health.Logger
	module string
}

func (l whatsmeowLogger) Errorf(msg string, args ...interface{}) {
	l.log("error", msg, args...)
}

func (l whatsmeowLogger) Warnf(msg string, args ...interface{}) {
	l.log("warn", msg, args...)
}

func (l whatsmeowLogger) Infof(msg string, args ...interface{}) {
	l.log("info", msg, args...)
}

func (l whatsmeowLogger) Debugf(msg string, args ...interface{}) {
	l.log("debug", msg, args...)
}

func (l whatsmeowLogger) Sub(module string) waLog.Logger {
	if l.module == "" {
		l.module = module
	} else {
		l.module += "/" + module
	}
	return l
}

func (l whatsmeowLogger) log(level, msg string, args ...interface{}) {
	if l.base == nil {
		return
	}
	l.base.Printf("whatsmeow level=%s module=%s msg=%q", level, l.module, fmt.Sprintf(msg, args...))
}
