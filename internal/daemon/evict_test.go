package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// twoSettings is a repository whose server two sessions run, each with the
// settings that the file had when it started. Both files were trusted, and no
// reload came between.
type twoSettings struct {
	d                  *Daemon
	sock, repoDir      string
	trustPath, cfgPath string
	older, newer       *pool.Upstream
	olderPID, newerPID int
}

func (s *twoSettings) write(t *testing.T, name, tag string) {
	t.Helper()
	s.cfgPath = writeRepoConfig(t, s.repoDir, map[string]config.ServerConfig{
		name: mockUpstreamConfig(config.ScopeSession, "rich", "--tag", tag),
	})
	trustRepoConfig(t, s.trustPath, s.cfgPath)
}

func (s *twoSettings) start(ctx context.Context, t *testing.T, sessionID, name string) (*pool.Upstream, int) {
	t.Helper()
	view := s.d.resolveEffectiveView(s.repoDir)
	u, _, err := s.d.startUpstream(ctx, view, sessionID, s.repoDir, name, view.cfg.Servers[name])
	require.NoError(t, err)
	return u, callRichToolDirect(ctx, t, u).PID
}

func startTwoSettings(ctx context.Context, t *testing.T, global map[string]config.ServerConfig) *twoSettings {
	t.Helper()
	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	for name, srv := range global {
		cfg.Servers[name] = srv
	}
	s := &twoSettings{repoDir: createTestGitRepo(t, "two-settings"), trustPath: config.TrustedPath(runtimeDir)}
	s.write(t, "up", "v1")
	s.sock, s.d = startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: s.trustPath,
		ConfigPath: writeTestConfig(t, runtimeDir, cfg),
		PoolOpts:   pool.Options{TerminateDuration: 200 * time.Millisecond},
	})
	s.older, s.olderPID = s.start(ctx, t, "a", "up")
	s.write(t, "up", "v2")
	s.newer, s.newerPID = s.start(ctx, t, "b", "up")
	return s
}

func TestAReloadStopsAServerWithEverySettingsItRunsWith(t *testing.T) {
	t.Parallel()
	for _, taken := range []string{"untrusted", "taken_out_of_the_file"} {
		t.Run(taken, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			s := startTwoSettings(ctx, t, map[string]config.ServerConfig{
				"global": mockUpstreamConfig(config.ScopeSession, "rich"),
			})
			_, globalPID := s.start(ctx, t, "a", "global")

			if taken == "untrusted" {
				untrustAndReload(ctx, t, s.sock, s.trustPath, s.cfgPath)
			} else {
				s.write(t, "other", "v1")
				_, err := NewClient(s.sock).Reload(ctx)
				require.NoError(t, err)
			}

			waitForProcessGone(t, s.olderPID)
			waitForProcessGone(t, s.newerPID)
			assert.True(t, testutil.ProcessAlive(globalPID), "a global server is not the repository's")
		})
	}
}

// A reload that finds the newer settings changed stops those alone, and drops
// what it noted of the server. The repository is still one to look at: a session
// runs the server with the older ones.
func TestARepositoryIsStillKnownAfterNewerSettingsAreStopped(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := startTwoSettings(ctx, t, nil)

	s.write(t, "up", "v3")
	_, err := NewClient(s.sock).Reload(ctx)
	require.NoError(t, err)
	waitForProcessGone(t, s.newerPID)
	require.True(t, testutil.ProcessAlive(s.olderPID), "a reload stops the settings it noted, not others")
	require.Empty(t, s.d.snapshotTrackedRepoServers())

	untrustAndReload(ctx, t, s.sock, s.trustPath, s.cfgPath)

	waitForProcessGone(t, s.olderPID)
}

func TestARefusalForLostTrustStopsEverySettingsOfThatServerOnly(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := startTwoSettings(ctx, t, nil)
	view := s.d.resolveEffectiveView(s.repoDir)
	cfg := view.cfg.Servers["up"]
	// Another server of the same repository, which the refusal is not about.
	s.cfgPath = writeRepoConfig(t, s.repoDir, map[string]config.ServerConfig{
		"up": cfg, "beside": mockUpstreamConfig(config.ScopeShared, "rich"),
	})
	trustRepoConfig(t, s.trustPath, s.cfgPath)
	_, besidePID := s.start(ctx, t, "a", "beside")
	_, err := config.NewTrustStore(s.trustPath).Untrust(s.cfgPath)
	require.NoError(t, err)

	key := poolServerKey(view, "up")
	s.d.discardUntrustedUpstream(view, "up", cfg, key, serverConfigToSpec(key, cfg), s.newer)

	waitForProcessGone(t, s.olderPID)
	waitForProcessGone(t, s.newerPID)
	assert.True(t, testutil.ProcessAlive(besidePID), "the reload stops the other servers")
}

// waitingContext closes waits when something first waits for it to end.
type waitingContext struct {
	context.Context
	once  sync.Once
	waits chan struct{}
}

func (c *waitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waits) })
	return c.Context.Done()
}

func TestAReloadEndsAStartThatSeveralCallsWaitFor(t *testing.T) {
	t.Parallel()
	for _, taken := range []string{"untrusted", "taken_out_of_the_file", "changed"} {
		t.Run(taken, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			pidFile, starts := filepath.Join(runtimeDir, "pid"), filepath.Join(runtimeDir, "starts")
			listing, never := filepath.Join(runtimeDir, "listing"), filepath.Join(runtimeDir, "never")
			trustPath := config.TrustedPath(runtimeDir)
			repoDir := createTestGitRepo(t, "several-wait")
			// The mock holds its tool list, and so its start, for 5 seconds.
			up := mockUpstreamConfig(config.ScopeSession, "meta", "--pid-file", pidFile, "--start-counter", starts,
				"--list-started-file", listing, "--list-release-file", never)
			write := func(name string, srv config.ServerConfig) (repoCfgPath string) {
				repoCfgPath = writeRepoConfig(t, repoDir, map[string]config.ServerConfig{name: srv})
				trustRepoConfig(t, trustPath, repoCfgPath)
				return repoCfgPath
			}
			repoCfgPath := write("up", up)
			sock, d := startTestDaemonWithInstance(t, Options{
				RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
				ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
				PoolOpts:   pool.Options{TerminateDuration: 200 * time.Millisecond},
			})
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			view := d.resolveEffectiveView(repoDir)
			answers := make(chan error, 3)
			for range cap(answers) {
				call := &waitingContext{Context: ctx, waits: make(chan struct{})}
				go func() {
					_, _, err := d.startUpstream(call, view, "session", repoDir, "up", view.cfg.Servers["up"])
					answers <- err
				}()
				select {
				case <-call.waits:
				case <-ctx.Done():
					t.Fatal("the call never waited for the start")
				}
			}
			waitForFile(t, listing)
			pid := waitForPID(t, pidFile)

			switch taken {
			case "untrusted":
				untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)
			case "taken_out_of_the_file":
				write("other", up)
			case "changed":
				other := up
				other.MaxInflight = 3
				write("up", other)
			}
			if taken != "untrusted" {
				_, err := NewClient(sock).Reload(ctx)
				require.NoError(t, err)
			}

			for range cap(answers) {
				select {
				case err := <-answers:
					require.ErrorIs(t, err, errRepoUntrusted)
				// Sooner than the start would end by itself.
				case <-time.After(3 * time.Second):
					t.Fatal("a call still waits for a server that was taken away")
				}
			}
			waitForProcessGone(t, pid)
			assert.Empty(t, d.pool.Status())
			assert.Equal(t, 1, countLines(t, starts))
		})
	}
}

// An empty prefix would take every server there is.
func TestARepositoryWithoutAPathHasNoServersToStop(t *testing.T) {
	match := withPoolKeyPrefix(repoPoolKeyPrefix("  "))

	assert.False(t, match(pool.UpstreamSpec{Name: "a-global-server"}))
}
