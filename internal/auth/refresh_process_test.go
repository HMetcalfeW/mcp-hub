package auth

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

const (
	refreshHelperEnv = "MCP_HUB_REFRESH_HELPER"
	processServer    = "shared"
)

// TestRefreshHelper is one of the other processes: each line on stdin asks for
// the access token the way the daemon does, and the answer goes to stdout. A
// line "refused <token>" first says that the server would not take that one.
func TestRefreshHelper(t *testing.T) {
	path := os.Getenv(refreshHelperEnv)
	if path == "" {
		t.Skip("only runs as the child of a refresh test")
	}
	handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: processServer, Store: NewFileStore(path)})
	fmt.Println("ready")
	for asked := bufio.NewScanner(os.Stdin); asked.Scan(); {
		var err error
		if old, refused := strings.CutPrefix(asked.Text(), "refused "); refused {
			err = handler.tokens.Rejected(context.Background(), old, unauthorized)
		}
		var source oauth2.TokenSource
		if err == nil {
			source, err = handler.TokenSource(context.Background())
		}
		var tok *oauth2.Token
		if err == nil {
			tok, err = source.Token()
		}
		if err != nil {
			fmt.Println("error", strconv.Quote(err.Error()))
			continue
		}
		fmt.Println("token", tok.AccessToken)
	}
}

type refreshProcess struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	answers *bufio.Scanner
}

func startRefreshProcess(t *testing.T, path string) *refreshProcess {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestRefreshHelper$")
	cmd.Env = append(os.Environ(), refreshHelperEnv+"="+path)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	p := &refreshProcess{cmd: cmd, stdin: stdin, answers: bufio.NewScanner(stdout)}
	require.Equal(t, "ready", p.line(t))
	return p
}

func (p *refreshProcess) ask(t *testing.T) {
	t.Helper()
	p.say(t, "token")
}

func (p *refreshProcess) say(t *testing.T, line string) {
	t.Helper()
	_, err := io.WriteString(p.stdin, line+"\n")
	require.NoError(t, err)
}

func (p *refreshProcess) line(t *testing.T) string {
	t.Helper()
	for p.answers.Scan() {
		line := p.answers.Text()
		if line == "ready" || strings.HasPrefix(line, "token ") || strings.HasPrefix(line, "error ") {
			return line
		}
	}
	t.Fatalf("the process ended without an answer: %v", p.answers.Err())
	return ""
}

// rotatingServer takes each refresh token once, and ends the session when an old
// one comes back.
type rotatingServer struct {
	mu        sync.Mutex
	seq       int
	ended     bool
	reused    int
	holdNext  bool
	held      chan struct{}
	succeeded int
}

func (s *rotatingServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	spent := r.PostFormValue("refresh_token")
	s.mu.Lock()
	if s.holdNext {
		s.holdNext = false
		s.mu.Unlock()
		close(s.held)
		<-r.Context().Done() // the asking process was killed; nothing was spent
		return
	}
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if s.ended || spent != "refresh-"+strconv.Itoa(s.seq) {
		s.ended = true
		s.reused++
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
		return
	}
	s.seq++
	s.succeeded++
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  "access-" + strconv.Itoa(s.seq),
		"refresh_token": "refresh-" + strconv.Itoa(s.seq),
		"token_type":    "Bearer",
		"expires_in":    3600,
	})
}

func (s *rotatingServer) counts() (succeeded, reused int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.succeeded, s.reused
}

func startRotatingServer(t *testing.T) (*rotatingServer, *FileStore) {
	t.Helper()
	issuer := &rotatingServer{held: make(chan struct{})}
	srv := httptest.NewServer(issuer)
	t.Cleanup(srv.Close)
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	require.NoError(t, store.Put(TokenRecord{
		Server:    processServer,
		ClientID:  "cid",
		TokenURL:  srv.URL,
		AuthStyle: oauth2.AuthStyleInParams,
		Token:     &oauth2.Token{AccessToken: "access-0", RefreshToken: "refresh-0", Expiry: time.Now().Add(-time.Hour)},
	}))
	return issuer, store
}

func TestOneRefreshAcrossProcesses(t *testing.T) {
	const processes, rounds = 20, 50
	issuer, store := startRotatingServer(t)
	all := make([]*refreshProcess, processes)
	for i := range all {
		all[i] = startRefreshProcess(t, store.Path())
	}

	for round := 1; round <= rounds; round++ {
		for _, p := range all {
			p.ask(t)
		}
		want := "token access-" + strconv.Itoa(round)
		for i, p := range all {
			require.Equal(t, want, p.line(t), "round %d, process %d", round, i)
		}
		succeeded, reused := issuer.counts()
		require.Equal(t, round, succeeded, "one refresh per round")
		require.Zero(t, reused, "a spent refresh token was sent")

		rec, err := store.Get(processServer)
		require.NoError(t, err)
		rec.Token.Expiry = time.Now().Add(-time.Hour)
		rec.UpdatedAt = time.Now()
		require.NoError(t, store.Put(*rec))
	}
}

func TestKilledLockHolderBlocksNobody(t *testing.T) {
	issuer, store := startRotatingServer(t)
	issuer.holdNext = true
	holder, waiter := startRefreshProcess(t, store.Path()), startRefreshProcess(t, store.Path())

	holder.ask(t)
	select {
	case <-issuer.held:
	case <-time.After(20 * time.Second):
		t.Fatal("no refresh request")
	}
	waiter.ask(t)
	require.NoError(t, holder.cmd.Process.Kill())

	assert.Equal(t, "token access-1", waiter.line(t))
	_, reused := issuer.counts()
	assert.Zero(t, reused)
}

// Two processes send the same token and are both refused.
func TestOneRefreshAcrossProcessesAfterARefusal(t *testing.T) {
	issuer, store := signedInFor(t, 2*time.Minute)
	processes := []*refreshProcess{startRefreshProcess(t, store.Path()), startRefreshProcess(t, store.Path())}

	for _, p := range processes {
		p.say(t, "refused access-0")
	}
	for _, p := range processes {
		require.Equal(t, "token access-1", p.line(t))
	}

	succeeded, reused := issuer.counts()
	assert.Equal(t, 1, succeeded)
	assert.Zero(t, reused)
}
