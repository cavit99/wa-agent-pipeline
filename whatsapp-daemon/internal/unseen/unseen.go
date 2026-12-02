package unseen

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.mau.fi/whatsmeow/types"
	_ "modernc.org/sqlite"

	"openclaw/whatsapp-daemon/internal/sqlite"
	"openclaw/whatsapp-daemon/internal/writer"
)

const (
	DefaultOverlap       int64 = 1800
	IngestMargin         int64 = 60
	HydratedSnippetChars       = 600
	quotedSnippetChars         = 200
	recentContextLimit         = 8
	recentContextSeconds       = 7 * 86400
)

var mediaTypes = map[string]bool{"image": true, "document": true, "video": true, "audio": true}

type Options struct {
	DBPath     string
	ConfigPath string
	Tenant     string
	StatePath  string
	Format     string
	SinceHours *float64
	NoAdvance  bool
	Now        func() time.Time
	Stdout     io.Writer
	Stderr     io.Writer
}

type configFile struct {
	Enabled bool                         `json:"enabled"`
	Groups  []map[string]json.RawMessage `json:"groups"`
}

type messageRow struct {
	ID                   string
	ChatJID              string
	ChatLabel            string
	SenderJID            sql.NullString
	SenderName           sql.NullString
	TS                   int64
	FromMe               bool
	MessageType          sql.NullString
	MediaType            sql.NullString
	MediaTitle           sql.NullString
	MediaPath            sql.NullString
	MediaLocalPath       sql.NullString
	MediaSize            sql.NullInt64
	MediaExtractedText   sql.NullString
	MediaExtractedBy     sql.NullString
	MediaHydratedAt      sql.NullInt64
	MediaHydrationStatus sql.NullString
	MediaSurfacedAt      sql.NullInt64
	ProviderContext      sql.NullString
	Text                 string
	NeedsSurfaceMark     bool
}

func DefaultStatePath(root, tenant string) string {
	return filepath.Join(root, "state", "whatsapp_seen_ts."+tenant)
}

func TenantGroupJIDs(configPath, tenant string) ([]string, error) {
	groups, err := tenantGroups(configPath, tenant)
	if err != nil {
		return nil, err
	}
	jids := make([]string, 0, len(groups))
	for _, group := range groups {
		jids = append(jids, group.jid)
	}
	return jids, nil
}

type tenantGroup struct {
	jid             string
	excludedSenders map[string]bool
}

func includeMessage(row messageRow, excludedSenders map[string]bool) bool {
	if writer.IsNoiseMessageType(nullString(row.MessageType)) {
		return false
	}
	if len(excludedSenders) == 0 {
		return true
	}
	identity, err := senderIdentity(nullString(row.SenderJID))
	return err != nil || !excludedSenders[identity]
}

func tenantGroups(configPath, tenant string) ([]tenantGroup, error) {
	b, err := os.ReadFile(configPath)
	if err != nil {
		return nil, err
	}
	var cfg configFile
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		return nil, nil
	}
	var groups []tenantGroup
	for _, group := range cfg.Groups {
		tenants, err := groupTenants(group)
		if err != nil {
			return nil, err
		}
		jid := strings.TrimSpace(rawString(group["jid"], ""))
		if jid == "" {
			continue
		}
		for _, groupTenant := range tenants {
			if groupTenant == tenant {
				policy := tenantGroup{jid: jid, excludedSenders: map[string]bool{}}
				if raw, ok := group["excluded_senders"]; ok {
					var senders []string
					if err := json.Unmarshal(raw, &senders); err != nil || strings.TrimSpace(string(raw)) == "null" {
						return nil, fmt.Errorf("group %s: excluded_senders must be a list of sender JIDs", jid)
					}
					for _, sender := range senders {
						normalized, err := senderIdentity(sender)
						if err != nil {
							return nil, fmt.Errorf("group %s: invalid excluded sender: %w", jid, err)
						}
						policy.excludedSenders[normalized] = true
					}
				}
				groups = append(groups, policy)
				break
			}
		}
	}
	return groups, nil
}

// Match authenticated PN/LID identities, never display names or message text.
func senderIdentity(raw string) (string, error) {
	jid, err := types.ParseJID(strings.TrimSpace(raw))
	if err != nil || jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
		return "", fmt.Errorf("expected a WhatsApp user or LID JID")
	}
	return jid.ToNonAD().String(), nil
}

func Run(ctx context.Context, opts Options) error {
	if opts.DBPath == "" {
		return fmt.Errorf("missing db path")
	}
	dsn := sqlite.FileDSN(opts.DBPath)
	if opts.NoAdvance {
		dsn += "&mode=ro"
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	return runWithDB(ctx, db, opts)
}

func runWithDB(ctx context.Context, db *sql.DB, opts Options) error {
	if opts.Format != "" && opts.Format != "markdown" && opts.Format != "json" {
		return fmt.Errorf("invalid --format %q; expected markdown or json", opts.Format)
	}
	if opts.Tenant == "" {
		return fmt.Errorf("unseen requires --tenant <name>")
	}
	if opts.ConfigPath == "" {
		return fmt.Errorf("missing config path")
	}
	if opts.StatePath == "" {
		return fmt.Errorf("missing state path")
	}
	out := opts.Stdout
	if out == nil {
		out = os.Stdout
	}
	errOut := opts.Stderr
	if errOut == nil {
		errOut = os.Stderr
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().Unix()
	groups, err := tenantGroups(opts.ConfigPath, opts.Tenant)
	if err != nil {
		return err
	}
	allowedJIDs := make([]string, 0, len(groups))
	exclusions := make(map[string]map[string]bool, len(groups))
	for _, group := range groups {
		allowedJIDs = append(allowedJIDs, group.jid)
		exclusions[group.jid] = group.excludedSenders
	}
	cutoff, err := cutoffFor(now, opts.StatePath, opts.SinceHours)
	if err != nil {
		return err
	}
	projection, err := messageProjection(ctx, db)
	if err != nil {
		return err
	}
	var count int
	var surfaceIDs []string
	byChat := make(map[string]*chatMessages)
	var chats []*chatMessages
	for row, err := range fetchUnseen(ctx, db, projection, allowedJIDs, cutoff) {
		if err != nil {
			return err
		}
		if !includeMessage(row, exclusions[row.ChatJID]) {
			continue
		}
		row.NeedsSurfaceMark = nullInt(row.MediaHydratedAt) != 0 && !row.MediaSurfacedAt.Valid
		if row.NeedsSurfaceMark {
			surfaceIDs = append(surfaceIDs, row.ID)
		}
		count++
		chat := byChat[row.ChatJID]
		if chat == nil {
			chat = &chatMessages{}
			byChat[row.ChatJID] = chat
			chats = append(chats, chat)
		}
		chat.unseen = append(chat.unseen, row)
	}
	// The unseen query is chronological, so each chat starts at its earliest
	// surviving message, including late hydration from before the cutoff.
	for _, chat := range chats {
		first := chat.unseen[0]
		chat.recent, err = fetchRecentContext(ctx, db, projection, first, exclusions[first.ChatJID])
		if err != nil {
			return err
		}
	}
	sort.Slice(chats, func(i, j int) bool {
		a, b := chats[i].unseen[0], chats[j].unseen[0]
		if a.ChatLabel == b.ChatLabel {
			return a.ChatJID < b.ChatJID
		}
		return a.ChatLabel < b.ChatLabel
	})
	if opts.Format == "json" {
		if err := writeJSON(out, cutoff, count, chats); err != nil {
			return err
		}
	} else {
		writeMarkdown(out, cutoff, count, chats)
	}
	if opts.NoAdvance {
		return nil
	}
	ingestTS, ok, err := latestOKIngestFinishedAt(ctx, db)
	if err != nil {
		return err
	}
	if !ok {
		fmt.Fprintln(errOut, "# WARNING: no successful ingest run on record; cursor unchanged.")
		return nil
	}
	maxAdvance := ingestTS - IngestMargin
	priorCursor, err := priorCursor(opts.StatePath)
	if err != nil {
		return err
	}
	if maxAdvance <= priorCursor {
		fmt.Fprintf(errOut, "# WARNING: latest OK ingest (%d) is not newer than cursor (%d); cursor unchanged.\n", ingestTS, priorCursor)
	} else {
		newCursor := maxAdvance
		if now < newCursor {
			newCursor = now
		}
		if err := atomicWriteText(opts.StatePath, strconv.FormatInt(newCursor, 10)); err != nil {
			return err
		}
	}
	return markSurfaced(ctx, db, surfaceIDs, now)
}

func groupTenants(group map[string]json.RawMessage) ([]string, error) {
	raw, ok := group["tenants"]
	if !ok {
		return nil, invalidTenantsError(group)
	}
	var values []any
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, invalidTenantsError(group)
	}
	if len(values) == 0 {
		return nil, invalidTenantsError(group)
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		tenant, ok := value.(string)
		if !ok {
			return nil, invalidTenantsError(group)
		}
		tenant = strings.TrimSpace(tenant)
		if tenant == "" {
			return nil, invalidTenantsError(group)
		}
		out = append(out, tenant)
	}
	return out, nil
}

func invalidTenantsError(group map[string]json.RawMessage) error {
	return fmt.Errorf("invalid or missing tenants for group %s: expected non-empty list of strings", rawString(group["jid"], "<missing jid>"))
}

func rawString(raw json.RawMessage, fallback string) string {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return fallback
}

func cutoffFor(now int64, statePath string, sinceHours *float64) (int64, error) {
	if sinceHours != nil {
		if *sinceHours == 0 {
			return 0, nil
		}
		return int64(float64(now) - *sinceHours*3600), nil
	}
	b, err := os.ReadFile(statePath)
	if err == nil {
		prior, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil {
			return now - 24*3600, nil
		}
		cutoff := prior - DefaultOverlap
		if cutoff < 0 {
			return 0, nil
		}
		return cutoff, nil
	}
	if os.IsNotExist(err) {
		return now - 24*3600, nil
	}
	return 0, err
}

func priorCursor(statePath string) (int64, error) {
	b, err := os.ReadFile(statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	prior, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, nil
	}
	return prior, nil
}

func fetchUnseen(ctx context.Context, db *sql.DB, projection string, allowedJIDs []string, cutoff int64) iter.Seq2[messageRow, error] {
	tenantClause := " and 0 = 1"
	args := make([]any, 0, len(allowedJIDs)+1)
	if len(allowedJIDs) > 0 {
		placeholders := strings.TrimRight(strings.Repeat("?,", len(allowedJIDs)), ",")
		tenantClause = " and chat_jid in (" + placeholders + ")"
		for _, jid := range allowedJIDs {
			args = append(args, jid)
		}
	}
	args = append(args, cutoff)
	return fetchRows(ctx, db, projection, `where from_me = 0
              `+tenantClause+`
              and (
                ts >= ?
                or (media_hydrated_at is not null and media_surfaced_at is null)
              )
			order by ts, id`, args...)
}

func fetchRecentContext(ctx context.Context, db *sql.DB, projection string, first messageRow, excludedSenders map[string]bool) ([]messageRow, error) {
	var recent []messageRow
	for row, err := range fetchRows(ctx, db, projection, `where chat_jid = ?
		and ts < ? and ts >= ? and deleted_or_missing = 0
		order by ts desc, id desc`, first.ChatJID, first.TS, first.TS-recentContextSeconds) {
		if err != nil {
			return nil, err
		}
		if !includeMessage(row, excludedSenders) || (strings.TrimSpace(row.Text) == "" && !hasMedia(row)) {
			continue
		}
		recent = append(recent, row)
		if len(recent) == recentContextLimit {
			break
		}
	}
	slices.Reverse(recent)
	return recent, nil
}

func messageProjection(ctx context.Context, db *sql.DB) (string, error) {
	var hasProviderContext bool
	err := db.QueryRowContext(ctx, `select exists (
		select 1 from pragma_table_info('whatsapp_messages') where name = 'provider_context'
	)`).Scan(&hasProviderContext)
	const columns = `select id, chat_jid, chat_label, sender_jid, sender_name, ts, from_me, message_type,
		media_type, media_title, media_path, media_local_path,
		media_size, media_extracted_text, media_extracted_by,
		media_hydrated_at, media_hydration_status, media_surfaced_at, coalesce(text,'')`
	if hasProviderContext {
		return columns + ", provider_context", err
	}
	return columns + ", null", err
}

func fetchRows(ctx context.Context, db *sql.DB, projection, clause string, args ...any) iter.Seq2[messageRow, error] {
	return func(yield func(messageRow, error) bool) {
		sqlRows, err := db.QueryContext(ctx, projection+" from whatsapp_messages "+clause, args...)
		if err != nil {
			yield(messageRow{}, err)
			return
		}
		defer sqlRows.Close()
		for sqlRows.Next() {
			var row messageRow
			if err := sqlRows.Scan(
				&row.ID, &row.ChatJID, &row.ChatLabel, &row.SenderJID, &row.SenderName, &row.TS, &row.FromMe, &row.MessageType,
				&row.MediaType, &row.MediaTitle, &row.MediaPath, &row.MediaLocalPath,
				&row.MediaSize, &row.MediaExtractedText, &row.MediaExtractedBy,
				&row.MediaHydratedAt, &row.MediaHydrationStatus, &row.MediaSurfacedAt,
				&row.Text, &row.ProviderContext,
			); err != nil {
				yield(messageRow{}, err)
				return
			}
			if !yield(row, nil) {
				return
			}
		}
		if err := sqlRows.Err(); err != nil {
			yield(messageRow{}, err)
		}
	}
}

func hasMedia(row messageRow) bool {
	return mediaTypes[strings.ToLower(nullString(row.MessageType))] ||
		nullString(row.MediaType) != "" || nullString(row.MediaPath) != "" || nullString(row.MediaLocalPath) != ""
}

func displayFor(row messageRow) string {
	mtype := strings.ToLower(nullString(row.MessageType))
	text := strings.TrimSpace(row.Text)
	var display string
	switch {
	case text != "":
		display = text
	case mediaTypes[mtype]:
		display = mediaPlaceholder(row)
	default:
		if mtype == "" {
			mtype = "unknown"
		}
		display = "[" + mtype + "]"
	}
	if !row.NeedsSurfaceMark {
		return display
	}
	extracted := strings.TrimSpace(nullString(row.MediaExtractedText))
	extractedBy := strings.TrimSpace(nullString(row.MediaExtractedBy))
	localPath := nullString(row.MediaLocalPath)
	if extracted != "" {
		snippet, truncated := truncateRunes(extracted, HydratedSnippetChars)
		snippet = strings.ReplaceAll(snippet, "\n", " / ")
		if truncated {
			snippet += "…"
		}
		tag := "extracted"
		if extractedBy != "" {
			tag = fmt.Sprintf("extracted (%s)", extractedBy)
		}
		return fmt.Sprintf("%s → %s: %s", display, tag, snippet)
	}
	if localPath != "" {
		return fmt.Sprintf("%s → file: %s (id: %s; open with `read` if action-relevant)", display, localPath, row.ID)
	}
	return display
}

func mediaPlaceholder(row messageRow) string {
	mtype := strings.ToLower(nullString(row.MessageType))
	if mtype == "" {
		mtype = "media"
	}
	parts := []string{mtype}
	title := strings.TrimSpace(nullString(row.MediaTitle))
	if title != "" && strings.Contains(title, ".") && utf8.RuneCountInString(title) <= 200 && !strings.Contains(title, "/") && !strings.Contains(title, "+") {
		parts = append(parts, title)
	} else if mediaPath := nullString(row.MediaPath); mediaPath != "" {
		if ext := filepath.Ext(mediaPath); ext != "" {
			parts = append(parts, "*"+ext)
		}
	}
	if size := nullInt(row.MediaSize); size != 0 {
		parts = append(parts, humanSize(size))
	}
	if len(parts) > 2 {
		return fmt.Sprintf("[%s: %s · %s]", parts[0], parts[1], parts[2])
	}
	if len(parts) == 2 {
		return fmt.Sprintf("[%s: %s]", parts[0], parts[1])
	}
	return "[" + parts[0] + "]"
}

func humanSize(n int64) string {
	const KB, MB, GB = int64(1024), int64(1024 * 1024), int64(1024 * 1024 * 1024)
	switch {
	case n < MB:
		return fmt.Sprintf("%.1fKB", float64(n)/float64(KB))
	case n < GB:
		return fmt.Sprintf("%.1fMB", float64(n)/float64(MB))
	default:
		return fmt.Sprintf("%.1fGB", float64(n)/float64(GB))
	}
}

type chatMessages struct {
	unseen []messageRow
	recent []messageRow
}

func writeMarkdown(out io.Writer, cutoff int64, count int, chats []*chatMessages) {
	if count == 0 {
		return
	}
	fmt.Fprintf(out, "# Unseen parent-group messages since %s\n", time.Unix(cutoff, 0).UTC().Format("2006-01-02 15:04 UTC"))
	fmt.Fprintf(out, "# %d messages across %d group(s)\n", count, len(chats))
	fmt.Fprintln(out)
	for _, chat := range chats {
		first := chat.unseen[0]
		fmt.Fprintf(out, "## %s — jid: `%s`  (%d messages)\n\n", first.ChatLabel, first.ChatJID, len(chat.unseen))
		if len(chat.recent) != 0 {
			fmt.Fprintln(out, "### Recent context (already seen, for thread continuity only)")
			writeMessages(out, chat.recent)
			fmt.Fprintln(out)
		}
		fmt.Fprintln(out, "### New messages")
		writeMessages(out, chat.unseen)
		fmt.Fprintln(out)
	}
}

func writeMessages(out io.Writer, messages []messageRow) {
	for _, msg := range messages {
		display := strings.ReplaceAll(displayFor(msg), "\n", " / ")
		display = strings.ReplaceAll(display, "\r", " ")
		sender := nullString(msg.SenderName)
		if sender == "" {
			sender = "?"
		}
		fmt.Fprintf(out, "- [%s] [%s] %s%s\n", time.Unix(msg.TS, 0).UTC().Format("Mon 02 Jan 2006 15:04"),
			sender, display, replySnippet(msg.ProviderContext))
	}
}

func replySnippet(raw sql.NullString) string {
	quote := quotedText(raw)
	if quote == "" {
		return ""
	}
	if runes := []rune(quote); len(runes) > quotedSnippetChars {
		quote = string(runes[:quotedSnippetChars-1]) + "…"
	}
	return " (replying to: " + strconv.Quote(quote) + ")"
}

func quotedText(raw sql.NullString) string {
	var provider writer.ProviderContext
	if !raw.Valid || json.Unmarshal([]byte(raw.String), &provider) != nil {
		return ""
	}
	return strings.Join(strings.Fields(provider.QuotedText), " ")
}

type jsonMessage struct {
	ID                   string `json:"id"`
	ChatJID              string `json:"chatJid"`
	ChatLabel            string `json:"chatLabel"`
	LocalTime            string `json:"localTime"`
	TS                   int64  `json:"ts"`
	SenderName           string `json:"senderName"`
	FromMe               bool   `json:"fromMe"`
	Text                 string `json:"text"`
	QuotedText           string `json:"quotedText"`
	MediaType            string `json:"mediaType"`
	MediaTitle           string `json:"mediaTitle"`
	MediaLocalPath       string `json:"mediaLocalPath"`
	MediaExtractedText   string `json:"mediaExtractedText"`
	MediaHydrationStatus string `json:"mediaHydrationStatus"`
}

func jsonMessages(rows []messageRow) []jsonMessage {
	messages := make([]jsonMessage, 0, len(rows))
	for _, row := range rows {
		messages = append(messages, jsonMessage{
			ID: row.ID, ChatJID: row.ChatJID, ChatLabel: row.ChatLabel,
			LocalTime: time.Unix(row.TS, 0).Local().Format(time.DateTime), TS: row.TS,
			SenderName: nullString(row.SenderName), FromMe: row.FromMe, Text: row.Text,
			QuotedText: quotedText(row.ProviderContext),
			MediaType:  nullString(row.MediaType), MediaTitle: nullString(row.MediaTitle),
			MediaLocalPath: nullString(row.MediaLocalPath), MediaExtractedText: nullString(row.MediaExtractedText),
			MediaHydrationStatus: nullString(row.MediaHydrationStatus),
		})
	}
	return messages
}

func writeJSON(out io.Writer, cutoff int64, count int, chats []*chatMessages) error {
	type jsonChat struct {
		ChatJID       string        `json:"chatJid"`
		ChatLabel     string        `json:"chatLabel"`
		RecentContext []jsonMessage `json:"recentContext"`
		Messages      []jsonMessage `json:"messages"`
	}
	response := struct {
		Cutoff int64      `json:"cutoff"`
		Count  int        `json:"count"`
		Chats  []jsonChat `json:"chats"`
	}{Cutoff: cutoff, Count: count, Chats: make([]jsonChat, 0, len(chats))}
	for _, chat := range chats {
		first := chat.unseen[0]
		response.Chats = append(response.Chats, jsonChat{
			ChatJID: first.ChatJID, ChatLabel: first.ChatLabel,
			RecentContext: jsonMessages(chat.recent), Messages: jsonMessages(chat.unseen),
		})
	}
	return json.NewEncoder(out).Encode(response)
}

func latestOKIngestFinishedAt(ctx context.Context, db *sql.DB) (int64, bool, error) {
	var ts sql.NullInt64
	// status='ok' means message text persisted; media failures are per-message.
	err := db.QueryRowContext(ctx, `select max(finished_at) from whatsapp_ingest_runs
            where status = 'ok' and dry_run = 0 and finished_at is not null`).Scan(&ts)
	if err != nil {
		return 0, false, err
	}
	if !ts.Valid {
		return 0, false, nil
	}
	return ts.Int64, true, nil
}

func markSurfaced(ctx context.Context, db *sql.DB, ids []string, now int64) error {
	if len(ids) == 0 {
		return nil
	}
	placeholders := strings.TrimRight(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids)+1)
	args = append(args, now)
	for _, id := range ids {
		args = append(args, id)
	}
	_, err := db.ExecContext(ctx, "update whatsapp_messages set media_surfaced_at = ? where id in ("+placeholders+")", args...)
	return err
}

func atomicWriteText(path, text string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".tmp."+strconv.Itoa(os.Getpid()))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := io.WriteString(f, text); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	cleanup = false
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func nullString(value sql.NullString) string {
	if !value.Valid {
		return ""
	}
	return value.String
}

func nullInt(value sql.NullInt64) int64 {
	if !value.Valid {
		return 0
	}
	return value.Int64
}

func truncateRunes(value string, limit int) (string, bool) {
	runes := []rune(value)
	if len(runes) <= limit {
		return value, false
	}
	return string(runes[:limit]), true
}
