package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/term"

	"openclaw/whatsapp-daemon/internal/auth"
	"openclaw/whatsapp-daemon/internal/backfill"
	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/control"
	"openclaw/whatsapp-daemon/internal/health"
	"openclaw/whatsapp-daemon/internal/lifecycle"
	"openclaw/whatsapp-daemon/internal/listener"
	"openclaw/whatsapp-daemon/internal/paths"
	"openclaw/whatsapp-daemon/internal/unseen"
	"openclaw/whatsapp-daemon/internal/watch"
	"openclaw/whatsapp-daemon/internal/writer"
)

func main() {
	code, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func run() (int, error) {
	mode := "serve"
	args := os.Args[1:]
	if len(args) > 0 && args[0] != "" && args[0][0] != '-' {
		mode = args[0]
		args = args[1:]
	}
	if mode == "help" {
		printUsage(os.Stdout)
		return 0, nil
	}
	switch mode {
	case "pair", "pair-serve", "managed-serve", "serve", "backfill", "unseen", "cron-check", "watch":
	default:
		return 1, fmt.Errorf("unknown mode %q; see help for available modes", mode)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return 1, err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if mode == "backfill" {
		return runBackfillClient(ctx, home, args)
	}
	if mode == "unseen" {
		return runUnseenCommand(ctx, home, args)
	}
	if mode == "cron-check" {
		return runCronCheckCommand(ctx, home, args)
	}
	if mode == "watch" {
		return runWatchCommand(ctx, home, args)
	}
	return runDaemonMode(ctx, home, mode, args)
}

func runDaemonMode(ctx context.Context, home, mode string, args []string) (int, error) {
	root := paths.Root(home)
	fs := flag.NewFlagSet("whatsapp-daemon "+mode, flag.ContinueOnError)
	fs.Usage = func() {
		printUsage(fs.Output())
		fmt.Fprintf(fs.Output(), "\nOptions for %s:\n", mode)
		fs.PrintDefaults()
	}
	cfgPath := fs.String("config", config.DefaultPath(home), "allowlist config")
	dbPath := fs.String("db", paths.DefaultDB(root), "message-store sqlite db")
	mediaRoot := fs.String("media-root", filepath.Join(root, "media-cache"), "media cache root")
	authDB := fs.String("auth-db", filepath.Join(root, "whatsapp-daemon", "auth.db"), "whatsmeow auth sqlite db")
	logPath := fs.String("log", filepath.Join(root, "whatsapp-daemon", "daemon.log"), "daemon log path")
	healthPath := fs.String("health", filepath.Join(root, "whatsapp-daemon", "health.json"), "health status path")
	controlSocket := fs.String("control-socket", control.DefaultSocketPath(home), "daemon control socket path")
	accountRoot := fs.String("account-root", "", "private isolated account directory")
	account := fs.String("account", "", "expected WhatsApp phone-number JID for the isolated account")

	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0, nil
		}
		return 1, err
	}

	if (*accountRoot == "") != (*account == "") || (mode == "pair-serve" || mode == "managed-serve") && *accountRoot == "" || mode == "pair" && *accountRoot != "" {
		return 1, fmt.Errorf("isolated accounts require --account-root and --account with serve, pair-serve, or managed-serve")
	}
	if *accountRoot != "" {
		if !auth.ValidAccount(*account) {
			return 1, fmt.Errorf("expected a WhatsApp phone-number account JID")
		}
		var override bool
		fs.Visit(func(f *flag.Flag) { override = override || f.Name != "account-root" && f.Name != "account" })
		if override || fs.NArg() != 0 {
			return 1, fmt.Errorf("isolated account paths are determined by --account-root")
		}
		syscall.Umask(0077)
		lease, err := lockAccountRoot(*accountRoot)
		if err != nil {
			return 1, err
		}
		defer lease.Close()
		if mode != "managed-serve" {
			if _, err := os.Lstat(filepath.Join(*accountRoot, lifecycle.StateName)); !os.IsNotExist(err) {
				return 1, fmt.Errorf("this account requires managed-serve")
			}
		}
		*cfgPath = filepath.Join(*accountRoot, "groups.json")
		*dbPath = filepath.Join(*accountRoot, "messages.sqlite")
		*mediaRoot = filepath.Join(*accountRoot, "media")
		*authDB = filepath.Join(*accountRoot, "auth.sqlite")
		*logPath = filepath.Join(*accountRoot, "collector.log")
		*healthPath = filepath.Join(*accountRoot, "health.json")
		*controlSocket = filepath.Join(*accountRoot, "collector.sock")
	}

	log, err := health.NewLogger(*logPath)
	if err != nil {
		return 1, err
	}
	defer log.Close()
	status := health.NewStatus(*healthPath)
	status.Account = *account
	stopHealth := make(chan struct{})
	go status.Run(stopHealth, time.Minute, log)
	defer close(stopHealth)

	var cfg *config.Manager
	if *accountRoot == "" {
		cfg, err = config.New(*cfgPath)
	} else {
		cfg, err = config.NewScoped(*cfgPath)
	}
	if err != nil {
		return 1, err
	}
	store, err := writer.New(*dbPath, *mediaRoot)
	if err != nil {
		return 1, err
	}
	defer store.Close()
	if *account != "" {
		if err := store.BindAccount(*account); err != nil {
			return 1, err
		}
	}
	if err := store.EnsureGroups(context.Background(), cfg.Groups()); err != nil {
		return 1, err
	}
	changes := &control.Changes{}
	h := &listener.Handler{Config: cfg, Store: store, Log: log, Status: status, OnChange: changes.NotifyChange}
	opts := auth.Options{AuthDB: *authDB, Config: cfg, Handler: h, Health: status, Log: log, Account: *account, PairOnStart: mode == "pair-serve"}

	if mode == "serve" || mode == "pair-serve" || mode == "managed-serve" {
		opts.ServeReady = func(ctx context.Context, state auth.ServeState) (io.Closer, error) {
			srv := &control.Server{
				SocketPath:    *controlSocket,
				Config:        cfg,
				Status:        status,
				Log:           log,
				Changes:       changes,
				GroupMetadata: control.NewGroupMetadataExecutor(state.Client, cfg),
				Executor: &control.DaemonBackfillExecutor{
					DBPath:   *dbPath,
					Config:   cfg,
					Client:   state.Client,
					OnDemand: state.OnDemandProcessed,
					Log:      log,
				},
			}
			if *accountRoot != "" {
				srv.Executor = nil
				srv.GroupMetadata = nil
			}
			if err := srv.Start(ctx); err != nil {
				return nil, err
			}
			return srv, nil
		}
		if *accountRoot == "" {
			startConfigReloaders(ctx, cfg, store, log)
		}
	}

	if mode == "managed-serve" {
		groups := cfg.Groups()
		policy, valid := cfg.ScopedPolicy()
		if len(groups) != 1 || !valid {
			return 1, fmt.Errorf("managed pairing requires one exact approved group")
		}
		m, err := lifecycle.Open(*accountRoot, *account, groups[0].JID, policy,
			func() bool { current, ok := cfg.ScopedPolicy(); return ok && current == policy }, status.Ready)
		if err != nil {
			return 1, err
		}
		manager, err := m.Listen(ctx)
		if err != nil {
			return 1, err
		}
		defer manager.Close()
		err = m.Run(ctx, func(call context.Context, path string, qr func(string, time.Duration) error, ready func() error) error {
			worker := opts
			handler := *opts.Handler
			handler.WithCapture = m.WithCapture
			worker.Handler = &handler
			worker.AuthDB = path
			worker.PairOnStart = qr != nil
			worker.OnPairQR = qr
			worker.ServeReady = func(ctx context.Context, s auth.ServeState) (io.Closer, error) {
				if err := ready(); err != nil {
					return nil, err
				}
				return opts.ServeReady(ctx, s)
			}
			defer func() { status.SetConnected(false); status.SetIPCListening(false); _ = status.Write() }()
			return auth.Serve(call, worker)
		})
		if err != nil && ctx.Err() == nil {
			return 1, err
		}
		return 0, nil
	}
	switch mode {
	case "pair":
		return 0, auth.Pair(ctx, opts)
	case "serve", "pair-serve":
		err := auth.Serve(ctx, opts)
		if *accountRoot != "" && err != nil {
			return 1, err
		}
		return 0, err
	default:
		return 1, fmt.Errorf("unknown mode %q", mode)
	}
}

func startConfigReloaders(ctx context.Context, cfg *config.Manager, store *writer.Writer, log *health.Logger) {
	go cfg.Watch(ctx, 2*time.Second, func(err error) {
		log.Printf("allowlist_reload_failed error=%q", err.Error())
	})
	groupChanges := cfg.Subscribe()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-groupChanges:
				if err := store.EnsureGroups(ctx, cfg.Groups()); err != nil {
					log.Printf("group_migration_failed error=%q", err.Error())
				} else {
					log.Printf("allowlist_reloaded groups=%d", cfg.Count())
				}
			}
		}
	}()
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-hup:
				if err := cfg.Reload(); err != nil {
					log.Printf("allowlist_reload_failed error=%q", err.Error())
				} else {
					_ = store.EnsureGroups(ctx, cfg.Groups())
					log.Printf("allowlist_reloaded groups=%d", cfg.Count())
				}
			}
		}
	}()
}

func runBackfillClient(ctx context.Context, home string, args []string) (int, error) {
	fs := flag.NewFlagSet("whatsapp-daemon backfill", flag.ContinueOnError)
	fs.Usage = func() {
		printUsage(fs.Output())
		fmt.Fprintln(fs.Output(), "\nOptions for backfill:")
		fs.PrintDefaults()
	}
	chatJID := fs.String("chat", "", "chat JID to backfill; must be allowlisted by the running daemon")
	tenant := fs.String("tenant", "", "optional tenant ownership check for this chat JID")
	beforeRaw := fs.String("before", "", "anchor before this timestamp: unix seconds, RFC3339, or YYYY-MM-DD")
	anchorMsgID := fs.String("anchor-msg-id", "", "optional exact local anchor message id")
	capturedSender := fs.String("captured-anchor-sender", "", "exact captured provider-header sender; requires anchor-msg-id and captured-anchor-at")
	capturedAt := fs.String("captured-anchor-at", "", "captured provider-header timestamp; does not create an archive row")
	capturedFromMe := fs.Bool("captured-anchor-from-me", false, "whether the captured header sender is the currently paired daemon")
	limit := fs.Int("limit", backfill.DefaultChunkSize, "maximum messages to request; capped at 50")
	controlSocket := fs.String("control-socket", control.DefaultSocketPath(home), "daemon control socket path")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0, nil
		}
		return 1, err
	}
	if *chatJID == "" {
		return 1, fmt.Errorf("backfill requires --chat <jid>")
	}
	before, err := backfill.ParseTimestamp(*beforeRaw)
	if err != nil {
		return 1, err
	}
	var beforeUnix int64
	if !before.IsZero() {
		beforeUnix = before.Unix()
	}
	var captured *control.Anchor
	if *capturedSender != "" || *capturedAt != "" || *capturedFromMe {
		if *anchorMsgID == "" || *capturedSender == "" || *capturedAt == "" || beforeUnix != 0 {
			return 1, fmt.Errorf("captured anchor requires exact message id, sender and timestamp, without before")
		}
		at, err := backfill.ParseTimestamp(*capturedAt)
		if err != nil || at.IsZero() {
			return 1, fmt.Errorf("invalid captured anchor timestamp")
		}
		captured = &control.Anchor{ChatJID: *chatJID, MsgID: *anchorMsgID, SenderJID: *capturedSender, Timestamp: at.Unix(), FromMe: *capturedFromMe}
		*anchorMsgID = ""
	}
	return control.RunBackfillClient(ctx, control.ClientOptions{
		SocketPath: *controlSocket,
		Request: control.Request{
			ChatJID:        *chatJID,
			Tenant:         *tenant,
			AnchorMsgID:    *anchorMsgID,
			BeforeUnix:     beforeUnix,
			Limit:          *limit,
			CapturedAnchor: captured,
		},
		Out:   os.Stdout,
		Human: term.IsTerminal(int(os.Stdout.Fd())),
	})
}

func runUnseenCommand(ctx context.Context, home string, args []string) (int, error) {
	root := paths.Root(home)
	fs := flag.NewFlagSet("whatsapp-daemon unseen", flag.ContinueOnError)
	fs.Usage = func() {
		printUsage(fs.Output())
		fmt.Fprintln(fs.Output(), "\nOptions for unseen:")
		fs.PrintDefaults()
	}
	dbPath := fs.String("db", paths.DefaultDB(root), "message-store sqlite db")
	cfgPath := fs.String("config", config.DefaultPath(home), "allowlist config")
	tenant := fs.String("tenant", "", "tenant scope for cursor + group filtering")
	statePath := fs.String("state", "", "override cursor state path")
	noAdvance := fs.Bool("no-advance", false, "don't write the new cutoff or surfaced-media markers")
	format := fs.String("format", "markdown", "output format (markdown or json)")
	var since optionalFloat
	fs.Var(&since, "since-hours", "hours of history. Default: since last successful advance, with 30 min overlap. Pass 0 for full history")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0, nil
		}
		return 1, err
	}
	if *tenant == "" {
		return 1, fmt.Errorf("unseen requires --tenant <name>")
	}
	if *format == "" {
		return 1, fmt.Errorf("invalid --format %q; expected markdown or json", *format)
	}
	state := *statePath
	if state == "" {
		state = unseen.DefaultStatePath(root, *tenant)
	}
	var sinceHours *float64
	if since.set {
		value := since.value
		sinceHours = &value
	}
	if err := unseen.Run(ctx, unseen.Options{
		DBPath:     *dbPath,
		ConfigPath: *cfgPath,
		Tenant:     *tenant,
		StatePath:  state,
		Format:     *format,
		SinceHours: sinceHours,
		NoAdvance:  *noAdvance,
		Stdout:     os.Stdout,
		Stderr:     os.Stderr,
	}); err != nil {
		return 1, err
	}
	return 0, nil
}

func runCronCheckCommand(ctx context.Context, home string, args []string) (int, error) {
	root := paths.Root(home)
	fs := flag.NewFlagSet("whatsapp-daemon cron-check", flag.ContinueOnError)
	fs.Usage = func() {
		printUsage(fs.Output())
		fmt.Fprintln(fs.Output(), "\nOptions for cron-check:")
		fs.PrintDefaults()
	}
	dbPath := fs.String("db", paths.DefaultDB(root), "message-store sqlite db")
	cfgPath := fs.String("config", config.DefaultPath(home), "allowlist config")
	tenant := fs.String("tenant", "", "tenant scope for cursor + group filtering")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0, nil
		}
		return 3, err
	}
	if *tenant == "" {
		return 3, fmt.Errorf("cron-check requires --tenant <name>")
	}
	err := unseen.Run(ctx, unseen.Options{
		DBPath:     *dbPath,
		ConfigPath: *cfgPath,
		Tenant:     *tenant,
		StatePath:  unseen.DefaultStatePath(root, *tenant),
		Stdout:     os.Stdout,
		Stderr:     os.Stderr,
	})
	if err != nil {
		return 3, err
	}
	return 0, nil
}

func runWatchCommand(ctx context.Context, home string, args []string) (int, error) {
	fs := flag.NewFlagSet("whatsapp-daemon watch", flag.ContinueOnError)
	fs.Usage = func() {
		printUsage(fs.Output())
		fmt.Fprintln(fs.Output(), "\nOptions for watch:")
		fs.PrintDefaults()
	}
	tenant := fs.String("tenant", "", "required tenant scope for change subscriptions")
	socket := fs.String("socket", control.DefaultSocketPath(home), "daemon control socket path")
	debounce := fs.Duration("debounce", 180*time.Second, "quiet window before emitting a batch")
	maxWait := fs.Duration("max-wait", 600*time.Second, "maximum time from first change to batch emission (at least debounce)")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0, nil
		}
		return 1, err
	}
	if fs.NArg() != 0 {
		return 1, fmt.Errorf("watch takes flags only")
	}
	if err := watch.Run(ctx, watch.Options{
		Tenant: *tenant, SocketPath: *socket, Debounce: *debounce, MaxWait: *maxWait, Out: os.Stdout,
	}); err != nil {
		return 1, err
	}
	return 0, nil
}

type optionalFloat struct {
	set   bool
	value float64
}

func (f *optionalFloat) Set(value string) error {
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return err
	}
	f.set = true
	f.value = parsed
	return nil
}

func (f *optionalFloat) String() string {
	if !f.set {
		return ""
	}
	return strconv.FormatFloat(f.value, 'g', -1, 64)
}

func printUsage(out io.Writer) {
	fmt.Fprintln(out, "Usage: whatsapp-daemon <pair|pair-serve|managed-serve|serve|backfill|unseen|cron-check|watch> [options]")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Subcommands:")
	fmt.Fprintln(out, "  pair        create or reuse whatsapp-daemon/auth.db and print a WhatsApp QR code when pairing is needed")
	fmt.Fprintln(out, "  pair-serve pair an isolated account and continue capturing in the same process")
	fmt.Fprintln(out, "  managed-serve serve an isolated account with a private pairing and capture control socket")
	fmt.Fprintln(out, "  serve       require an existing pair, listen for allowlisted group messages, write DB rows, media, health.json, and control.sock")
	fmt.Fprintln(out, "  backfill    ask the running serve daemon to request ON_DEMAND history sync over control.sock")
	fmt.Fprintln(out, "  unseen      print unseen parent-group messages for a tenant")
	fmt.Fprintln(out, "  cron-check  cron wrapper around unseen; exits 3 on internal error")
	fmt.Fprintln(out, "  watch       stream debounced tenant change batches as JSON lines over control.sock")
}
