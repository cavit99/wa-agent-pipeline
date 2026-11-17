package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"time"

	"rsc.io/qr"
)

type Actor struct {
	Subject            string `json:"subject"`
	MembershipRevision int64  `json:"membershipRevision"`
	ExpiresAt          int64  `json:"expiresAt"`
}
type Request struct {
	Action           string `json:"action"`
	Account          string `json:"account"`
	Group            string `json:"group"`
	PolicySHA256     string `json:"policySha256"`
	ExpectedRevision int64  `json:"expectedRevision"`
	OperationID      string `json:"operationId"`
	AttemptID        string `json:"attemptId"`
	Actor            Actor  `json:"actor"`
}
type Attempt struct {
	ID                 string `json:"id"`
	Subject            string `json:"subject"`
	MembershipRevision int64  `json:"membershipRevision"`
	ExpiresAt          int64  `json:"expiresAt"`
	Status             string `json:"status"`
}
type Receipt struct {
	ID                 string `json:"id"`
	Action             string `json:"action"`
	Subject            string `json:"subject"`
	MembershipRevision int64  `json:"membershipRevision"`
	PreviousRevision   int64  `json:"previousRevision"`
	AttemptID          string `json:"attemptId,omitempty"`
	At                 int64  `json:"at"`
}
type State struct {
	Version      int      `json:"version"`
	Account      string   `json:"account"`
	Group        string   `json:"group"`
	PolicySHA256 string   `json:"policySha256"`
	Revision     int64    `json:"revision"`
	Paused       bool     `json:"paused"`
	AuthFile     string   `json:"authFile"`
	Attempt      *Attempt `json:"attempt,omitempty"`
	Receipt      *Receipt `json:"receipt,omitempty"`
}
type View struct {
	Revision         int64  `json:"revision"`
	Paused           bool   `json:"paused"`
	Linked           bool   `json:"linked"`
	AttemptID        string `json:"attemptId,omitempty"`
	AttemptState     string `json:"attemptState,omitempty"`
	AttemptExpiresAt int64  `json:"attemptExpiresAt,omitempty"`
	QRPNG            []byte `json:"qrPng,omitempty"`
	QRExpiresAt      int64  `json:"qrExpiresAt,omitempty"`
}

type Manager struct {
	mu        sync.RWMutex
	root      string
	state     State
	wake      chan struct{}
	code      []byte
	codeUntil int64
	linked    func() bool
	current   func() bool
}

const StateName = "lifecycle.json"
const SocketName = "lifecycle.sock"

var opaqueID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var subjectID = regexp.MustCompile(`^[a-f0-9]{64}$`)
var savedAuth = regexp.MustCompile(`^auth(?:-[A-Za-z0-9_-]{1,64})?\.sqlite$`)

func Open(root, account, group, policy string, current, linked func() bool) (*Manager, error) {
	m := &Manager{root: root, wake: make(chan struct{}, 1), current: current, linked: linked,
		state: State{Version: 1, Account: account, Group: group, PolicySHA256: policy, AuthFile: "auth.sqlite"}}
	path := filepath.Join(root, StateName)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return m, m.save(m.state)
	} else if err != nil {
		return nil, err
	}
	if err := privateFile(path); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var state State
	if len(raw) > 8192 || json.Unmarshal(raw, &state) != nil || state.Version != 1 || state.Account != account ||
		state.Group != group || state.PolicySHA256 != policy || !savedAuth.MatchString(state.AuthFile) {
		return nil, errors.New("collector lifecycle binding changed")
	}
	if state.Attempt != nil && (!opaqueID.MatchString(state.Attempt.ID) || !subjectID.MatchString(state.Attempt.Subject)) {
		return nil, errors.New("invalid stored pairing attempt")
	}
	m.state = state
	if m.pending() {
		// A crash may have left a second provider device in the attempt file.
		// Preserve it and the selected credentials for recovery.
		state.Attempt = copyAttempt(state.Attempt)
		state.Attempt.Status = "interrupted"
		state.Paused = true
		state.Revision++
		return m, m.save(state)
	}
	return m, nil
}

func privateFile(path string) error {
	s, err := os.Lstat(path)
	if err != nil {
		return err
	}
	owner, ok := s.Sys().(*syscall.Stat_t)
	if !ok || !s.Mode().IsRegular() || s.Mode().Perm() != 0600 || owner.Nlink != 1 || int(owner.Uid) != os.Getuid() {
		return errors.New("unsafe collector lifecycle file")
	}
	return nil
}

func copyAttempt(attempt *Attempt) *Attempt {
	copy := *attempt
	return &copy
}

func (m *Manager) save(next State) error {
	body, err := json.Marshal(next)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(m.root, ".lifecycle-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	parent, err := os.Open(m.root)
	if err != nil {
		return err
	}
	defer parent.Close()
	if err = os.Rename(f.Name(), filepath.Join(m.root, StateName)); err != nil {
		return err
	}
	m.state = next
	return parent.Sync()
}

// WithCapture serializes pause with new message commits. Pending media belongs
// to messages already accepted and can finish independently.
func (m *Manager) WithCapture(commit func() error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.state.Paused {
		return nil
	}
	return commit()
}

func (m *Manager) pending() bool {
	return m.state.Attempt != nil && m.state.Attempt.Status == "awaiting-scan"
}
func (m *Manager) notify() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}
func (m *Manager) clearQR() {
	clear(m.code)
	m.code = nil
	m.codeUntil = 0
}
func sameActor(a *Attempt, b Actor) bool {
	return a != nil && a.Subject == b.Subject && a.MembershipRevision == b.MembershipRevision
}
func (m *Manager) view(request Request, now int64) View {
	out := View{Revision: m.state.Revision, Paused: m.state.Paused, Linked: m.linked() && !m.pending()}
	if attempt := m.state.Attempt; attempt != nil {
		out.AttemptState = attempt.Status
		out.AttemptExpiresAt = attempt.ExpiresAt
		if sameActor(attempt, request.Actor) {
			out.AttemptID = attempt.ID
			if request.AttemptID == attempt.ID && m.pending() && attempt.ExpiresAt > now && m.codeUntil > now {
				out.QRPNG = bytes.Clone(m.code)
				out.QRExpiresAt = m.codeUntil
			}
		}
	}
	return out
}

func (m *Manager) Apply(request Request) (View, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UnixMilli()
	if !m.current() || request.Account != m.state.Account || request.Group != m.state.Group ||
		request.PolicySHA256 != m.state.PolicySHA256 || !subjectID.MatchString(request.Actor.Subject) ||
		request.Actor.MembershipRevision < 1 || request.Actor.ExpiresAt <= now || request.Actor.ExpiresAt > now+30000 {
		return View{}, errors.New("scope_changed")
	}
	if request.Action == "status" {
		return m.view(request, now), nil
	}
	if !opaqueID.MatchString(request.OperationID) || request.ExpectedRevision < 0 {
		return View{}, errors.New("invalid_operation")
	}
	if receipt := m.state.Receipt; receipt != nil && receipt.ID == request.OperationID {
		if receipt.Action != request.Action || receipt.Subject != request.Actor.Subject ||
			receipt.MembershipRevision != request.Actor.MembershipRevision || receipt.PreviousRevision != request.ExpectedRevision ||
			receipt.AttemptID != request.AttemptID {
			return View{}, errors.New("operation_changed")
		}
		return m.view(request, now), nil
	}
	next := m.state
	if request.ExpectedRevision != next.Revision {
		return View{}, errors.New("revision_changed")
	}
	reconnect := false
	switch request.Action {
	case "pause":
		if m.pending() {
			return View{}, errors.New("pairing_in_progress")
		}
		next.Paused = true
	case "resume":
		if m.pending() || !m.linked() {
			return View{}, errors.New("verified_link_required")
		}
		next.Paused = false
	case "pair":
		if m.pending() {
			return View{}, errors.New("pairing_in_progress")
		}
		candidate := filepath.Join(m.root, "auth-"+request.OperationID+".sqlite")
		if _, err := os.Lstat(candidate); !errors.Is(err, os.ErrNotExist) {
			return View{}, errors.New("pairing_attempt_already_used")
		}
		next.Paused = true
		next.Attempt = &Attempt{ID: request.OperationID, Subject: request.Actor.Subject, MembershipRevision: request.Actor.MembershipRevision,
			ExpiresAt: now + (5 * time.Minute).Milliseconds(), Status: "awaiting-scan"}
		reconnect = true
	case "cancel":
		if !m.pending() || request.AttemptID != next.Attempt.ID || !sameActor(next.Attempt, request.Actor) {
			return View{}, errors.New("pairing_attempt_changed")
		}
		next.Attempt = copyAttempt(next.Attempt)
		next.Attempt.Status = "cancelled"
		reconnect = true
	default:
		return View{}, errors.New("invalid_operation")
	}
	next.Revision++
	next.Receipt = &Receipt{ID: request.OperationID, Action: request.Action, Subject: request.Actor.Subject,
		MembershipRevision: request.Actor.MembershipRevision, PreviousRevision: request.ExpectedRevision,
		AttemptID: request.AttemptID, At: now}
	err := m.save(next)
	if reconnect && m.state.Revision == next.Revision {
		m.clearQR()
		m.notify()
	}
	if err != nil {
		return View{}, err
	}
	return m.view(request, now), nil
}

type Start func(ctx context.Context, authFile string, onQR func(string, time.Duration) error, onReady func() error) error

func (m *Manager) Run(ctx context.Context, start Start) error {
	for ctx.Err() == nil {
		m.mu.Lock()
		select {
		case <-m.wake:
		default:
		}
		file := m.state.AuthFile
		var attempt *Attempt
		if m.pending() {
			attempt = copyAttempt(m.state.Attempt)
			file = "auth-" + attempt.ID + ".sqlite"
		}
		m.mu.Unlock()
		path := filepath.Join(m.root, file)
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			p := path + suffix
			if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
				if err := privateFile(p); err != nil {
					return err
				}
			}
		}
		call, cancel := context.WithCancel(ctx)
		var show func(string, time.Duration) error
		ready := func() error { return nil }
		var expiry <-chan time.Time
		var timer *time.Timer
		if attempt != nil {
			timer = time.NewTimer(time.Until(time.UnixMilli(attempt.ExpiresAt)))
			expiry = timer.C
			show = func(value string, duration time.Duration) error {
				if len(value) > 4096 || duration <= 0 {
					return errors.New("invalid provider QR")
				}
				code, err := qr.Encode(value, qr.L)
				if err != nil {
					return err
				}
				m.mu.Lock()
				defer m.mu.Unlock()
				if !m.pending() || m.state.Attempt.ID != attempt.ID {
					return context.Canceled
				}
				m.clearQR()
				m.code = code.PNG()
				m.codeUntil = min(attempt.ExpiresAt, time.Now().Add(duration).UnixMilli())
				return nil
			}
			ready = func() error {
				m.mu.Lock()
				defer m.mu.Unlock()
				if !m.current() || !m.pending() || m.state.Attempt.ID != attempt.ID || attempt.ExpiresAt <= time.Now().UnixMilli() {
					return context.Canceled
				}
				next := m.state
				next.Attempt = copyAttempt(next.Attempt)
				next.Attempt.Status = "linked"
				next.AuthFile = file
				next.Revision++
				m.clearQR()
				// Paused stays true until a newly authenticated resume.
				return m.save(next)
			}
		}
		finished := make(chan error, 1)
		go func() { finished <- start(call, path, show, ready) }()
		failure := "failed"
		joined := false
		select {
		case <-ctx.Done():
		case <-m.wake:
		case <-expiry:
			m.mu.RLock()
			done := attempt != nil && m.state.Attempt.ID == attempt.ID && m.state.Attempt.Status == "linked"
			m.mu.RUnlock()
			if done {
				// The successfully linked session serves continuously.
				select {
				case <-ctx.Done():
				case <-m.wake:
				case <-finished:
					joined = true
				}
			} else {
				failure = "expired"
			}
		case <-finished:
			joined = true
		}
		cancel()
		if timer != nil {
			timer.Stop()
		}
		if !joined {
			<-finished
		}
		m.mu.Lock()
		if attempt != nil && m.pending() && m.state.Attempt.ID == attempt.ID {
			next := m.state
			next.Attempt = copyAttempt(next.Attempt)
			next.Attempt.Status = failure
			next.Revision++
			m.clearQR()
			if err := m.save(next); err != nil {
				m.mu.Unlock()
				return err
			}
		}
		retryPair := m.pending()
		m.mu.Unlock()
		if !retryPair {
			select {
			case <-ctx.Done():
			case <-m.wake:
			case <-time.After(3 * time.Second):
			}
		}
	}
	return ctx.Err()
}

func (m *Manager) Listen(ctx context.Context) (io.Closer, error) {
	path := filepath.Join(m.root, SocketName)
	if st, err := os.Lstat(path); err == nil {
		owner, ok := st.Sys().(*syscall.Stat_t)
		if !ok || st.Mode()&os.ModeSocket == 0 || int(owner.Uid) != os.Getuid() || st.Mode().Perm() != 0600 {
			return nil, errors.New("unsafe lifecycle socket")
		}
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	raw, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		raw.Close()
		return nil, err
	}
	server := &http.Server{ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 4096}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "application/json")
		if r.Method != "POST" || r.URL.Path != "/v1/lifecycle" || r.URL.RawQuery != "" {
			http.NotFound(w, r)
			return
		}
		var request Request
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF {
			w.WriteHeader(400)
			return
		}
		view, err := m.Apply(request)
		if err != nil {
			w.WriteHeader(409)
			return
		}
		_ = json.NewEncoder(w).Encode(view)
	})
	go func() { _ = server.Serve(raw) }()
	context.AfterFunc(ctx, func() { _ = server.Close() })
	return server, nil
}
