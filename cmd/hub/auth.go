package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// loginOpenBrowser overrides browser launching in unit tests; nil uses the OS default.
var loginOpenBrowser func(ctx context.Context, rawURL string) error

type loginArgs struct {
	server          string
	noBrowser       bool
	noConsentPrompt bool
	clientID        string
	clientSecret    string
}

func runLogin(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseLoginArgs(args, streams)
	if done {
		return code
	}

	srv, repoPath, err := resolveOAuthServer(parsed.server)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	authDir, err := config.AuthDir()
	if err != nil {
		writef(streams.stderr, "error: resolve auth dir: %v\n", err)
		return exitError
	}
	store := auth.NewFileStore(config.TokensPath(authDir))
	storeKey := daemon.TokenStoreKey(repoPath, parsed.server)

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, err := auth.Login(sigCtx, auth.LoginOptions{
		Server:          parsed.server,
		TokenKey:        storeKey,
		Endpoint:        srv.URL,
		Store:           store,
		ClientID:        parsed.clientID,
		ClientSecret:    parsed.clientSecret,
		NoBrowser:       parsed.noBrowser,
		NoConsentPrompt: parsed.noConsentPrompt,
		OpenBrowser:     loginOpenBrowser,
		PromptOut:       streams.stderr,
		Logger:          slog.New(slog.DiscardHandler),
		ErrorLog:        log.Default(),
	})
	if err != nil {
		writef(streams.stderr, "error: login failed for %q: %v\n", parsed.server, err)
		return exitError
	}

	bestEffortReload(sigCtx, streams.stderr)

	if err := writeLoginConfirmation(streams.stdout, parsed.server, res); err != nil {
		writef(streams.stderr, "error: write output: %v\n", err)
		return exitError
	}
	return exitOK
}

func parseLoginArgs(args []string, streams appIO) (loginArgs, int, bool) {
	fs := newFlagSet("login")
	noBrowser := fs.Bool("no-browser", false, "do not launch a browser automatically; print the login URL")
	noConsentPrompt := fs.Bool("no-consent-prompt", false, "do not add prompt=consent to a request for offline_access")
	clientIDFlag := fs.String("client-id", "", "optional preregistered OAuth client_id")
	clientSecretEnvFlag := fs.String("client-secret-env", "", "environment variable name holding preregistered OAuth client_secret")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printLoginUsage(streams.stdout)
			return loginArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printLoginUsage(streams.stderr)
		return loginArgs{}, exitUsage, true
	}

	if len(positionals) == 0 {
		writeString(streams.stderr, "error: server name is required\n\n")
		printLoginUsage(streams.stderr)
		return loginArgs{}, exitUsage, true
	}
	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[1])
		printLoginUsage(streams.stderr)
		return loginArgs{}, exitUsage, true
	}

	clientID := strings.TrimSpace(*clientIDFlag)
	clientSecret, code, failed := resolveLoginClientSecret(clientID, *clientSecretEnvFlag, streams)
	if failed {
		return loginArgs{}, code, true
	}

	return loginArgs{
		server:          positionals[0],
		noBrowser:       *noBrowser,
		noConsentPrompt: *noConsentPrompt,
		clientID:        clientID,
		clientSecret:    clientSecret,
	}, exitOK, false
}

func resolveLoginClientSecret(clientID, rawSecretEnv string, streams appIO) (string, int, bool) {
	if rawSecretEnv == "" {
		return "", exitOK, false
	}
	if err := netutil.ValidateEnvVarName("--client-secret-env", rawSecretEnv); err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return "", exitError, true
	}
	if clientID == "" {
		writeString(streams.stderr, "error: --client-secret-env requires --client-id\n\n")
		printLoginUsage(streams.stderr)
		return "", exitUsage, true
	}
	val, ok := os.LookupEnv(rawSecretEnv)
	if !ok || strings.TrimSpace(val) == "" {
		writef(streams.stderr, "error: environment variable %q is not set or empty\n", rawSecretEnv)
		return "", exitError, true
	}
	return val, exitOK, false
}

func resolveOAuthServer(serverName string) (config.ServerConfig, string, error) {
	cfgPath, err := config.ConfigPath()
	if err != nil {
		return config.ServerConfig{}, "", fmt.Errorf("resolve config path: %w", err)
	}
	globalCfg, err := config.Load(cfgPath)
	if err != nil {
		return config.ServerConfig{}, "", err
	}

	merged, err := resolveEffectiveServerConfig(globalCfg, currentWorkingDir(), serverName)
	if err != nil {
		return config.ServerConfig{}, "", err
	}
	if _, isUntrusted := merged.UntrustedServers[serverName]; isUntrusted {
		return config.ServerConfig{}, "", errors.New(daemon.UntrustedServerMessage(serverName, merged.TrustStatus))
	}

	srv, ok := merged.Config.Servers[serverName]
	if !ok {
		return config.ServerConfig{}, "", fmt.Errorf("server %q not found in config", serverName)
	}
	if srv.Transport != config.TransportHTTP {
		return config.ServerConfig{}, "", fmt.Errorf("server %q uses transport %q; hub login only supports http servers with auth = %q", serverName, srv.Transport, config.AuthOAuth)
	}
	if srv.Auth != config.AuthOAuth {
		return config.ServerConfig{}, "", fmt.Errorf("server %q uses auth %q; hub login requires auth = %q", serverName, srv.Auth, config.AuthOAuth)
	}
	var repoPath string
	if slices.Contains(merged.RepoServers, serverName) {
		repoPath = merged.RepoPath
	}
	return srv, repoPath, nil
}

func resolveEffectiveServerConfig(global *config.Config, cwd, serverName string) (*config.MergedConfig, error) {
	var store *config.TrustStore
	if trustPath, err := config.DefaultTrustedPath(); err == nil {
		store = config.NewTrustStore(trustPath)
	}
	merged, err := config.ResolveRepoConfig(global, cwd, store)
	if err == nil {
		return merged, nil
	}
	// Preserve global server logins even if cwd contains an invalid or forbidden .mcp-hub.toml.
	if _, inGlobal := global.Servers[serverName]; inGlobal {
		return config.MergeRepoConfig(global, nil, ""), nil
	}
	return nil, err
}

func writeLoginConfirmation(w io.Writer, displayName string, res *auth.LoginResult) error {
	if displayName == "" {
		displayName = res.Server
	}
	var details []string
	if len(res.Scopes) > 0 {
		details = append(details, "scopes="+strings.Join(res.Scopes, ","))
	}
	if !res.ExpiresAt.IsZero() {
		details = append(details, "expires="+res.ExpiresAt.UTC().Format(time.RFC3339))
	}
	if res.HasRefresh {
		details = append(details, "refresh=yes")
	}
	endpoint := config.RedactURL(res.Endpoint)
	if len(details) > 0 {
		_, err := fmt.Fprintf(w, "authenticated server %s (%s; %s)\n", displayName, endpoint, strings.Join(details, ", "))
		return err
	}
	_, err := fmt.Fprintf(w, "authenticated server %s (%s)\n", displayName, endpoint)
	return err
}

func runLogout(ctx context.Context, args []string, streams appIO) int {
	fs := newFlagSet("logout")
	if code, done := parseFlags(fs, args, streams, printLogoutUsage); done {
		return code
	}
	if fs.NArg() != 1 {
		writeString(streams.stderr, "error: exactly one server name is required\n\n")
		printLogoutUsage(streams.stderr)
		return exitUsage
	}

	serverName := fs.Arg(0)
	authDir, err := config.AuthDir()
	if err != nil {
		writef(streams.stderr, "error: resolve auth dir: %v\n", err)
		return exitError
	}
	store := auth.NewFileStore(config.TokensPath(authDir))
	storeKey := daemon.TokenStoreKey(resolveLogoutRepoPath(serverName), serverName)
	if err := auth.Logout(store, storeKey); err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	bestEffortReload(ctx, streams.stderr)

	if _, err := fmt.Fprintf(streams.stdout, "logged out of server %s\n", serverName); err != nil {
		writef(streams.stderr, "error: write output: %v\n", err)
		return exitError
	}
	return exitOK
}

// resolveLogoutRepoPath determines whether serverName belongs to the current
// repository's .mcp-hub.toml (rather than global config.toml) so `hub logout`
// removes the matching repo-scoped key in tokens.json, even after `hub untrust`.
func resolveLogoutRepoPath(serverName string) string {
	if cfgPath, err := config.ConfigPath(); err == nil {
		if globalCfg, loadErr := config.Load(cfgPath); loadErr == nil {
			if _, inGlobal := globalCfg.Servers[serverName]; inGlobal {
				return ""
			}
		}
	}
	repoPath, found, err := config.FindRepoConfig(currentWorkingDir())
	if err != nil || !found {
		return ""
	}
	repo, err := config.LoadRepoConfig(repoPath)
	if err != nil {
		return ""
	}
	if _, inRepo := repo.Servers[serverName]; inRepo {
		return repo.Path
	}
	return ""
}

func printLoginUsage(w io.Writer) {
	writeString(w, `Usage: hub login <server> [--no-browser] [--no-consent-prompt] [--client-id <id>] [--client-secret-env <VAR>]

Options:
  --no-browser           Print the authorization URL without opening a browser
  --no-consent-prompt    Do not add prompt=consent to a request for offline_access
  --client-id            Optional preregistered OAuth client ID
  --client-secret-env    Environment variable name holding preregistered client secret (requires --client-id)
`)
}

func printLogoutUsage(w io.Writer) {
	writeString(w, `Usage: hub logout <server>
`)
}
