package daemon

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestAcquireDaemonLock(t *testing.T) {
	t.Parallel()

	t.Run("creates 0700 dir, 0600 lockfile, writes PID, rejects second holder", func(t *testing.T) {
		t.Parallel()
		base := shortTempDir(t)
		runtimeDir := filepath.Join(base, "rt")
		// Pre-create with permissive mode to verify AcquireDaemonLock tightens it to 0700.
		require.NoError(t, os.MkdirAll(runtimeDir, 0o755))

		lock, err := AcquireDaemonLock(runtimeDir)
		require.NoError(t, err)
		t.Cleanup(func() { _ = lock.Release() })

		dirInfo, err := os.Stat(runtimeDir)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

		lockPath := config.LockPath(runtimeDir)
		fileInfo, err := os.Stat(lockPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), fileInfo.Mode().Perm())

		pidBytes, err := os.ReadFile(lockPath)
		require.NoError(t, err)
		assert.Equal(t, strconv.Itoa(os.Getpid()), strings.TrimSpace(string(pidBytes)))

		// Second acquisition while held returns ErrAlreadyRunning.
		second, err := AcquireDaemonLock(runtimeDir)
		assert.Nil(t, second)
		require.ErrorIs(t, err, ErrAlreadyRunning)

		// Release is idempotent and allows re-acquisition.
		require.NoError(t, lock.Release())
		require.NoError(t, lock.Release())

		reacquired, err := AcquireDaemonLock(runtimeDir)
		require.NoError(t, err)
		require.NoError(t, reacquired.Release())
	})

	t.Run("nil lock release is safe", func(t *testing.T) {
		t.Parallel()
		var l *Lock
		assert.NoError(t, l.Release())
	})

	t.Run("empty runtimeDir rejected", func(t *testing.T) {
		t.Parallel()
		_, err := AcquireDaemonLock("   ")
		assert.Error(t, err)
	})

	t.Run("runtimeDir obstructed by regular file fails", func(t *testing.T) {
		t.Parallel()
		base := shortTempDir(t)
		blocker := filepath.Join(base, "not-a-dir")
		require.NoError(t, os.WriteFile(blocker, []byte("x"), 0o600))

		_, err := AcquireDaemonLock(blocker)
		assert.Error(t, err)
	})
	t.Run("lockfile obstructed by directory fails", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		require.NoError(t, os.MkdirAll(config.LockPath(runtimeDir), 0o700))

		_, err := AcquireDaemonLock(runtimeDir)
		assert.Error(t, err)
	})
}

func TestVersionMismatchError(t *testing.T) {
	t.Parallel()

	withPID := &VersionMismatchError{
		DaemonVersion: "1.0.0",
		ClientVersion: "2.0.0",
		DaemonPID:     4242,
	}
	require.ErrorIs(t, withPID, ErrVersionMismatch)
	assert.Contains(t, withPID.Error(), "1.0.0")
	assert.Contains(t, withPID.Error(), "2.0.0")
	assert.Contains(t, withPID.Error(), "4242")

	withoutPID := &VersionMismatchError{
		DaemonVersion: "1.0.0",
		ClientVersion: "2.0.0",
	}
	require.ErrorIs(t, withoutPID, ErrVersionMismatch)
	assert.Contains(t, withoutPID.Error(), "1.0.0")
	assert.NotContains(t, withoutPID.Error(), "pid ")
}

func TestEnsureRunningFastPath(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "2.1.0",
	})

	spawnCalled := false
	spawnFn := func(_ context.Context) error {
		spawnCalled = true
		return errors.New("spawn should not be called on fast path")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	t.Run("healthy daemon matches version without spawning", func(t *testing.T) {
		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ClientVersion: "2.1.0",
			SpawnFunc:     spawnFn,
		})
		require.NoError(t, err)
		assert.False(t, spawnCalled)
		assert.Equal(t, "ok", health.Status)
		assert.Equal(t, "2.1.0", health.Version)
		assert.Equal(t, os.Getpid(), health.PID)
	})

	t.Run("healthy daemon version mismatch returns typed error", func(t *testing.T) {
		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ClientVersion: "9.9.9",
			SpawnFunc:     spawnFn,
		})
		assert.Nil(t, health)
		require.ErrorIs(t, err, ErrVersionMismatch)

		var mismatch *VersionMismatchError
		require.ErrorAs(t, err, &mismatch)
		assert.Equal(t, "2.1.0", mismatch.DaemonVersion)
		assert.Equal(t, "9.9.9", mismatch.ClientVersion)
		assert.Equal(t, os.Getpid(), mismatch.DaemonPID)
	})
}

func TestEnsureRunningSlowPathStaleSocketAndAutostart(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())

	// Create a stale api.sock placeholder to verify EnsureRunning cleans it before spawning.
	sockPath := config.SocketPath(runtimeDir)
	require.NoError(t, os.WriteFile(sockPath, []byte("stale"), 0o600))

	daemonCtx, daemonCancel := context.WithCancel(context.Background())
	daemonErrCh := make(chan error, 1)
	var started atomic.Bool
	t.Cleanup(func() {
		daemonCancel()
		if started.Load() {
			select {
			case err := <-daemonErrCh:
				_ = err
			case <-time.After(5 * time.Second):
			}
		}
	})

	var staleRemovedBeforeSpawn bool
	spawnFn := func(_ context.Context) error {
		_, statErr := os.Stat(sockPath)
		staleRemovedBeforeSpawn = os.IsNotExist(statErr)

		d, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "3.0.0",
		})
		if err != nil {
			return err
		}
		started.Store(true)
		go func() {
			daemonErrCh <- d.Run(daemonCtx)
		}()
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	health, err := EnsureRunning(ctx, EnsureOptions{
		RuntimeDir:    runtimeDir,
		ConfigPath:    cfgPath,
		ClientVersion: "3.0.0",
		SpawnFunc:     spawnFn,
		StartTimeout:  3 * time.Second,
		PollInterval:  20 * time.Millisecond,
	})
	require.NoError(t, err)
	assert.True(t, staleRemovedBeforeSpawn, "stale api.sock should be removed before SpawnFunc runs")
	assert.Equal(t, "3.0.0", health.Version)
	assert.Equal(t, os.Getpid(), health.PID)
}

func TestEnsureRunningConcurrentRace(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())

	var (
		mu       sync.Mutex
		cancels  []context.CancelFunc
		wg       sync.WaitGroup
		winCount atomic.Int32
	)
	t.Cleanup(func() {
		mu.Lock()
		for _, c := range cancels {
			c()
		}
		mu.Unlock()
		wg.Wait()
	})

	spawnFn := func(_ context.Context) error {
		d, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "4.0.0",
		})
		if err != nil {
			return err
		}
		dCtx, dCancel := context.WithCancel(context.Background())
		mu.Lock()
		cancels = append(cancels, dCancel)
		mu.Unlock()

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := d.Run(dCtx); err == nil {
				winCount.Add(1)
			}
		}()
		return nil
	}

	const callers = 10
	var (
		callerWG sync.WaitGroup
		results  = make([]*HealthResponse, callers)
		errs     = make([]error, callers)
	)
	for i := range callers {
		callerWG.Add(1)
		go func(idx int) {
			defer callerWG.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			results[idx], errs[idx] = EnsureRunning(ctx, EnsureOptions{
				RuntimeDir:    runtimeDir,
				ConfigPath:    cfgPath,
				ClientVersion: "4.0.0",
				SpawnFunc:     spawnFn,
				StartTimeout:  4 * time.Second,
				PollInterval:  20 * time.Millisecond,
			})
		}(i)
	}
	callerWG.Wait()

	for i := range callers {
		require.NoError(t, errs[i], "caller %d failed", i)
		require.NotNil(t, results[i])
		assert.Equal(t, "4.0.0", results[i].Version)
		assert.Equal(t, results[0].PID, results[i].PID)
	}

	// Shut down all spawned daemons and confirm exactly one won hubd.lock and ran to completion.
	mu.Lock()
	for _, c := range cancels {
		c()
	}
	cancels = nil
	mu.Unlock()
	wg.Wait()
	assert.Equal(t, int32(1), winCount.Load())
}

func TestEnsureRunningErrors(t *testing.T) {
	t.Parallel()

	t.Run("empty runtime dir rejected", func(t *testing.T) {
		t.Parallel()
		_, err := EnsureRunning(context.Background(), EnsureOptions{})
		assert.Error(t, err)
	})

	t.Run("canceled context fails fast", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := EnsureRunning(ctx, EnsureOptions{RuntimeDir: runtimeDir})
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("spawn func error propagates", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		boom := errors.New("exec failed")

		_, err := EnsureRunning(context.Background(), EnsureOptions{
			RuntimeDir: runtimeDir,
			SpawnFunc: func(_ context.Context) error {
				return boom
			},
		})
		assert.ErrorIs(t, err, boom)
	})

	t.Run("times out when spawned daemon never serves health", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)

		_, err := EnsureRunning(context.Background(), EnsureOptions{
			RuntimeDir:   runtimeDir,
			SpawnFunc:    func(_ context.Context) error { return nil },
			StartTimeout: 120 * time.Millisecond,
			PollInterval: 20 * time.Millisecond,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "timed out")
	})

	t.Run("detects version mismatch after autostart", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		dCtx, dCancel := context.WithCancel(context.Background())
		doneCh := make(chan error, 1)
		t.Cleanup(func() {
			dCancel()
			if runErr := <-doneCh; runErr != nil {
				t.Errorf("unexpected daemon error on shutdown: %v", runErr)
			}
		})

		_, err := EnsureRunning(context.Background(), EnsureOptions{
			RuntimeDir:    runtimeDir,
			ConfigPath:    cfgPath,
			ClientVersion: "9.0.0",
			StartTimeout:  3 * time.Second,
			PollInterval:  20 * time.Millisecond,
			SpawnFunc: func(_ context.Context) error {
				d, newErr := New(Options{
					RuntimeDir: runtimeDir,
					ConfigPath: cfgPath,
					CacheDir:   filepath.Join(runtimeDir, "cache"),
					AuthDir:    filepath.Join(runtimeDir, "auth"),
					Version:    "1.0.0",
				})
				if newErr != nil {
					return newErr
				}
				go func() {
					doneCh <- d.Run(dCtx)
				}()
				return nil
			},
		})
		require.ErrorIs(t, err, ErrVersionMismatch)
		var mismatch *VersionMismatchError
		require.ErrorAs(t, err, &mismatch)
		assert.Equal(t, "1.0.0", mismatch.DaemonVersion)
		assert.Equal(t, "9.0.0", mismatch.ClientVersion)
	})

	t.Run("lock already held skips spawn and polls until context canceled", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		lock, err := AcquireDaemonLock(runtimeDir)
		require.NoError(t, err)
		t.Cleanup(func() { _ = lock.Release() })

		spawnCalled := false
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()

		_, err = EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:   runtimeDir,
			StartTimeout: 2 * time.Second,
			PollInterval: 20 * time.Millisecond,
			SpawnFunc: func(_ context.Context) error {
				spawnCalled = true
				return nil
			},
		})
		assert.False(t, spawnCalled)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestDefaultSpawnFunc(t *testing.T) {
	t.Run("spawns detached daemon and writes 0600 hubd.log", func(t *testing.T) {
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		authDir := filepath.Join(runtimeDir, "auth")
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		t.Setenv(testSpawnEnv, "1")
		t.Setenv(config.EnvConfigPath, cfgPath)
		t.Setenv(config.EnvRuntimeDir, runtimeDir)
		t.Setenv(config.EnvCacheDir, cacheDir)
		t.Setenv(config.EnvAuthDir, authDir)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ConfigPath:    cfgPath,
			CacheDir:      cacheDir,
			ClientVersion: "test-spawn-1.0",
			SpawnFunc:     DefaultSpawnFunc(runtimeDir),
			StartTimeout:  4 * time.Second,
			PollInterval:  25 * time.Millisecond,
		})
		require.NoError(t, err)
		require.NotNil(t, health)
		t.Cleanup(func() {
			_ = syscall.Kill(health.PID, syscall.SIGTERM)
			reapOrWaitProcessGone(t, health.PID)
		})

		assert.Equal(t, "test-spawn-1.0", health.Version)
		assert.NotEqual(t, os.Getpid(), health.PID)

		logPath := config.LogPath(runtimeDir)
		info, err := os.Stat(logPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

		logBytes, err := os.ReadFile(logPath)
		require.NoError(t, err)
		assert.Contains(t, string(logBytes), "test detached daemon starting")
	})

	t.Run("default spawn path propagates CacheDir via MCP_HUB_CACHE_DIR", func(t *testing.T) {
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "isolated-cache")
		authDir := filepath.Join(runtimeDir, "isolated-auth")
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		t.Setenv(testSpawnEnv, "1")
		t.Setenv(config.EnvCacheDir, filepath.Join(runtimeDir, "other-cache"))
		t.Setenv(config.EnvAuthDir, filepath.Join(runtimeDir, "other-auth"))

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ConfigPath:    cfgPath,
			CacheDir:      cacheDir,
			AuthDir:       authDir,
			ClientVersion: "test-spawn-1.0",
			StartTimeout:  4 * time.Second,
			PollInterval:  25 * time.Millisecond,
		})
		require.NoError(t, err)
		require.NotNil(t, health)
		t.Cleanup(func() {
			_ = syscall.Kill(health.PID, syscall.SIGTERM)
			reapOrWaitProcessGone(t, health.PID)
		})

		// Triggering POST /v1/sync writes catalog.json into the propagated CacheDir.
		c := NewClient(config.SocketPath(runtimeDir))
		_, err = c.Sync(ctx, SyncRequest{})
		require.NoError(t, err)
		_, statErr := os.Stat(config.CatalogPath(cacheDir))
		assert.NoError(t, statErr)
	})

	t.Run("default spawn path propagates AuthDir via MCP_HUB_AUTH_DIR", func(t *testing.T) {
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		authDir := filepath.Join(runtimeDir, "propagated-auth")

		httpSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
			tag:           "spawn-auth-ok",
			requireBearer: "spawn-token-123",
		})
		require.NoError(t, auth.NewFileStore(config.TokensPath(authDir)).Put(auth.TokenRecord{
			Server:   "oauth_spawn",
			Endpoint: httpSrv.server.URL,
			Token: &oauth2.Token{
				AccessToken: "spawn-token-123",
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(time.Hour),
			},
		}))

		cfg := config.Default()
		cfg.Servers["oauth_spawn"] = config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       httpSrv.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		}
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		t.Setenv(testSpawnEnv, "1")
		// Set ambient env to an empty dir so sync succeeds ONLY if EnsureOptions.AuthDir overrides it.
		t.Setenv(config.EnvAuthDir, filepath.Join(runtimeDir, "empty-ambient-auth"))

		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()

		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ConfigPath:    cfgPath,
			CacheDir:      cacheDir,
			AuthDir:       authDir,
			ClientVersion: "test-spawn-1.0",
			StartTimeout:  4 * time.Second,
			PollInterval:  25 * time.Millisecond,
		})
		require.NoError(t, err)
		require.NotNil(t, health)
		t.Cleanup(func() {
			_ = syscall.Kill(health.PID, syscall.SIGTERM)
			reapOrWaitProcessGone(t, health.PID)
		})

		c := NewClient(config.SocketPath(runtimeDir))
		callResp, err := c.CallTool(ctx, ToolCallRequest{ID: "oauth_spawn__ping"})
		require.NoError(t, err)
		assert.False(t, callResp.IsError)
	})

	t.Run("negative cases for DefaultSpawnFunc", func(t *testing.T) {
		t.Parallel()
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		require.ErrorIs(t, DefaultSpawnFunc(shortTempDir(t))(canceledCtx), context.Canceled)
		assert.Error(t, DefaultSpawnFunc("")(context.Background()))
	})
}

func TestEnsureRunningF6ShutdownRaceAndRespawn(t *testing.T) {
	t.Parallel()

	t.Run("re-acquires hubd.lock and spawns once shutting-down holder releases lock", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		// Simulate a shutting-down daemon still holding hubd.lock with no healthy socket.
		heldLock, err := AcquireDaemonLock(runtimeDir)
		require.NoError(t, err)
		t.Cleanup(func() { _ = heldLock.Release() })

		dCtx, dCancel := context.WithCancel(context.Background())
		doneCh := make(chan error, 1)
		var spawned atomic.Int32
		t.Cleanup(func() {
			dCancel()
			if spawned.Load() > 0 {
				select {
				case runErr := <-doneCh:
					_ = runErr
				case <-time.After(5 * time.Second):
				}
			}
		})

		go func() {
			time.Sleep(100 * time.Millisecond)
			_ = heldLock.Release()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ConfigPath:    cfgPath,
			CacheDir:      cacheDir,
			ClientVersion: "5.0.0",
			StartTimeout:  3 * time.Second,
			PollInterval:  20 * time.Millisecond,
			SpawnFunc: func(_ context.Context) error {
				d, newErr := New(Options{
					RuntimeDir: runtimeDir,
					ConfigPath: cfgPath,
					CacheDir:   cacheDir,
					AuthDir:    filepath.Join(runtimeDir, "auth"),
					Version:    "5.0.0",
				})
				if newErr != nil {
					return newErr
				}
				spawned.Add(1)
				go func() {
					doneCh <- d.Run(dCtx)
				}()
				return nil
			},
		})
		require.NoError(t, err)
		require.NotNil(t, health)
		assert.Equal(t, "5.0.0", health.Version)
		assert.Equal(t, int32(1), spawned.Load())
	})

	t.Run("re-spawns after grace backoff when first spawned daemon fails before listening", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		dCtx, dCancel := context.WithCancel(context.Background())
		doneCh := make(chan error, 1)
		var attempts atomic.Int32
		t.Cleanup(func() {
			dCancel()
			if attempts.Load() >= 2 {
				select {
				case runErr := <-doneCh:
					_ = runErr
				case <-time.After(5 * time.Second):
				}
			}
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		health, err := EnsureRunning(ctx, EnsureOptions{
			RuntimeDir:    runtimeDir,
			ConfigPath:    cfgPath,
			CacheDir:      cacheDir,
			ClientVersion: "5.1.0",
			StartTimeout:  3 * time.Second,
			PollInterval:  20 * time.Millisecond,
			SpawnFunc: func(_ context.Context) error {
				n := attempts.Add(1)
				if n == 1 {
					// Simulate daemon crashing on boot before binding api.sock.
					return nil
				}
				d, newErr := New(Options{
					RuntimeDir: runtimeDir,
					ConfigPath: cfgPath,
					CacheDir:   cacheDir,
					AuthDir:    filepath.Join(runtimeDir, "auth"),
					Version:    "5.1.0",
				})
				if newErr != nil {
					return newErr
				}
				go func() {
					doneCh <- d.Run(dCtx)
				}()
				return nil
			},
		})
		require.NoError(t, err)
		require.NotNil(t, health)
		assert.Equal(t, "5.1.0", health.Version)
		assert.GreaterOrEqual(t, attempts.Load(), int32(2))
	})

	t.Run("isUnreachableSocketErr distinguishes dial/socket errors from application and context errors", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			err  error
			want bool
		}{
			{name: "nil error", err: nil, want: false},
			{name: "context canceled", err: context.Canceled, want: false},
			{name: "context deadline", err: context.DeadlineExceeded, want: false},
			{name: "generic http error", err: errors.New("GET /v1/health failed (status 500)"), want: false},
			{name: "os.ErrNotExist", err: os.ErrNotExist, want: true},
			{name: "syscall.ENOENT", err: syscall.ENOENT, want: true},
			{name: "syscall.ECONNREFUSED", err: syscall.ECONNREFUSED, want: true},
			{name: "net.OpError dial", err: &net.OpError{Op: "dial", Net: "unix", Err: errors.New("broken")}, want: true},
			{name: "net.OpError read", err: &net.OpError{Op: "read", Net: "unix", Err: errors.New("eof")}, want: false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				assert.Equal(t, tc.want, isUnreachableSocketErr(tc.err))
			})
		}
	})
}
