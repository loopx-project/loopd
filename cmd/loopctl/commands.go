package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const Version = "0.5.0"

const (
	DefaultWatchTimeoutMS    = 25000
	WatchClientTimeoutBuffer = 5 * time.Second
)

const (
	ExitOK        = 0
	ExitRPCError  = 1
	ExitUsageConn = 2
)

type globalConfig struct {
	socket    string
	authToken string
	timeout   time.Duration
	pretty    bool
	envelope  bool
}

type optInt64 struct {
	set bool
	val int64
}

func (o *optInt64) String() string {
	if !o.set {
		return ""
	}
	return strconv.FormatInt(o.val, 10)
}

func (o *optInt64) Set(s string) error {
	v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return err
	}
	o.val = v
	o.set = true
	return nil
}

type optBool struct {
	set bool
	val bool
}

func (o *optBool) String() string {
	if !o.set {
		return "false"
	}
	return strconv.FormatBool(o.val)
}

func (o *optBool) Set(s string) error {
	v, err := strconv.ParseBool(strings.TrimSpace(s))
	if err != nil {
		return err
	}
	o.val = v
	o.set = true
	return nil
}

func (o *optBool) IsBoolFlag() bool { return true }

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			*s = append(*s, part)
		}
	}
	return nil
}

type repeatedString []string

func (s *repeatedString) String() string { return strings.Join(*s, ",") }

func (s *repeatedString) Set(v string) error {
	if trimmed := strings.TrimSpace(v); trimmed != "" {
		*s = append(*s, trimmed)
	}
	return nil
}

type int64List []int64

func (l *int64List) String() string {
	parts := make([]string, len(*l))
	for i, v := range *l {
		parts[i] = strconv.FormatInt(v, 10)
	}
	return strings.Join(parts, ",")
}

func (l *int64List) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.ParseInt(part, 10, 64)
		if err != nil || n <= 0 {
			return fmt.Errorf("invalid sequence number %q (must be integer > 0)", part)
		}
		*l = append(*l, n)
	}
	return nil
}

type durationFlag struct{ target *time.Duration }

func (d *durationFlag) String() string {
	if d.target == nil {
		return DefaultTimeout.String()
	}
	return d.target.String()
}

func (d *durationFlag) Set(s string) error {
	v, err := time.ParseDuration(strings.TrimSpace(s))
	if err != nil {
		return fmt.Errorf("invalid duration %q (example: 5s, 500ms)", s)
	}
	if v <= 0 {
		return fmt.Errorf("timeout must be > 0, got %s", v)
	}
	*d.target = v
	return nil
}

func registerGlobalFlags(fs *flag.FlagSet, cfg *globalConfig) {
	fs.StringVar(&cfg.socket, "socket", cfg.socket, "Unix domain socket path")
	fs.StringVar(&cfg.socket, "s", cfg.socket, "Unix domain socket path")
	fs.StringVar(&cfg.authToken, "auth-token", cfg.authToken, "Bearer auth token (default $LOOPD_AUTH_TOKEN)")
	fs.Var(&durationFlag{target: &cfg.timeout}, "timeout", "Dial/read timeout duration")
	fs.Var(&durationFlag{target: &cfg.timeout}, "t", "Dial/read timeout duration")
	fs.BoolVar(&cfg.pretty, "pretty", cfg.pretty, "Pretty-print JSON output")
	fs.BoolVar(&cfg.envelope, "envelope", cfg.envelope, "Print full NDJSON response envelope")
	fs.BoolVar(&cfg.envelope, "raw", cfg.envelope, "Alias for --envelope")
}

func setTrims(p map[string]any, kv ...string) {
	for i := 0; i+1 < len(kv); i += 2 {
		if s := strings.TrimSpace(kv[i+1]); s != "" {
			p[kv[i]] = s
		}
	}
}
func setOpts(p map[string]any, kv ...any) {
	for i := 0; i+1 < len(kv); i += 2 {
		k := kv[i].(string)
		switch v := kv[i+1].(type) {
		case string:
			if v != "" {
				p[k] = v
			}
		case optInt64:
			if v.set {
				p[k] = v.val
			}
		case optBool:
			if v.set {
				p[k] = v.val
			}
		case []string:
			if len(v) > 0 {
				p[k] = v
			}
		case []int64:
			if len(v) > 0 {
				p[k] = v
			}
		}
	}
}
func bindFlags(fs *flag.FlagSet, pairs ...any) {
	for i := 0; i+1 < len(pairs); i += 2 {
		for _, name := range strings.Split(pairs[i+1].(string), ",") {
			switch ptr := pairs[i].(type) {
			case *string:
				fs.StringVar(ptr, name, "", "")
			case flag.Value:
				fs.Var(ptr, name, "")
			}
		}
	}
}
func setJSON(p map[string]any, k, flagName, s string) error {
	if s == "" {
		return nil
	}
	raw, err := parseJSONArg(flagName, s)
	if err != nil {
		return err
	}
	p[k] = raw
	return nil
}

// Run executes loopctl with the given argv and streams, returning the Unix exit code.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	cfg := globalConfig{timeout: DefaultTimeout}

	rootFS := flag.NewFlagSet("loopctl", flag.ContinueOnError)
	rootFS.SetOutput(io.Discard)
	registerGlobalFlags(rootFS, &cfg)
	var showVersion bool
	rootFS.BoolVar(&showVersion, "version", false, "Print version")
	rootFS.BoolVar(&showVersion, "v", false, "Print version")

	if err := rootFS.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printRootUsage(stdout)
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl: %v\n", err)
		return ExitUsageConn
	}
	if showVersion {
		if len(rootFS.Args()) > 0 {
			fmt.Fprintf(stderr, "loopctl version: unexpected arguments: %s\n", strings.Join(rootFS.Args(), " "))
			return ExitUsageConn
		}
		fmt.Fprintf(stdout, "loopctl %s\n", Version)
		return ExitOK
	}

	rest := rootFS.Args()
	if len(rest) == 0 {
		printRootUsage(stderr)
		return ExitUsageConn
	}

	switch rest[0] {
	case "help":
		if len(rest) > 1 {
			fmt.Fprintf(stderr, "loopctl help: unexpected arguments: %s\n", strings.Join(rest[1:], " "))
			return ExitUsageConn
		}
		printRootUsage(stdout)
		return ExitOK
	case "version":
		if len(rest) > 1 {
			fmt.Fprintf(stderr, "loopctl version: unexpected arguments: %s\n", strings.Join(rest[1:], " "))
			return ExitUsageConn
		}
		fmt.Fprintf(stdout, "loopctl %s\n", Version)
		return ExitOK
	case "health":
		return runNoArgRPC(&cfg, "health", "system.health", rest[1:], stdout, stderr)
	case "stats":
		return runNoArgRPC(&cfg, "stats", "system.stats", rest[1:], stdout, stderr)
	case "shutdown":
		return runNoArgRPC(&cfg, "shutdown", "system.shutdown", rest[1:], stdout, stderr)
	case "rpc":
		return runRPC(&cfg, rest[1:], stdin, stdout, stderr)
	case "daemon":
		return runDaemon(&cfg, rest[1:], stdout, stderr)
	case "goal":
		return runGoal(&cfg, rest[1:], stdout, stderr)
	case "task":
		return runTask(&cfg, rest[1:], stdout, stderr)
	case "lease":
		return runLease(&cfg, rest[1:], stdout, stderr)
	case "turn":
		return runTurn(&cfg, rest[1:], stdout, stderr)
	case "budget":
		return runBudget(&cfg, rest[1:], stdout, stderr)
	case "verify":
		return runVerify(&cfg, rest[1:], stdout, stderr)
	case "board":
		return runBoard(&cfg, rest[1:], stdout, stderr)
	case "auth":
		return runAuth(&cfg, rest[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "loopctl: unknown command %q (run 'loopctl --help')\n", rest[0])
		return ExitUsageConn
	}
}

func printRootUsage(w io.Writer) {
	fmt.Fprint(w, `loopctl - thin static CLI for loopd over Unix domain socket

Usage:
  loopctl [global flags] <command> [subcommand] [flags]

Global flags:
  --socket, -s <path>    UDS path (default $LOOPD_SOCKET or ~/.loopd/loopd.sock)
  --auth-token <token>   Auth credential token (default $LOOPD_AUTH_TOKEN)
  --timeout, -t <dur>    RPC timeout (default 5s)
  --pretty               Pretty-print JSON output
  --envelope, --raw      Emit full NDJSON response envelope
  --version, -v          Print version
  --help, -h             Show help

Commands:
  health                 Check daemon health (system.health)
  stats                  Show daemon and WAL stats (system.stats)
  shutdown               Gracefully stop daemon (system.shutdown)
  rpc <method> [json]    Invoke any protocol RPC method directly
  daemon                 Manage loopd process (start|stop|status)
  goal                   Goal lifecycle (create|get|list|transition)
  task                   Task DAG operations (add|get|list|claim|complete|fail|supersede|wait|requeue)
  lease                  Fenced leases (acquire|renew|release|sweep)
  turn                   Turn & ledger (begin|event|settle|recover|ledger|watch)
  budget                 Budget accounting (configure|admit|spend|void|release|status)
  verify                 Verifier gates (register-gate|record-result|decide-human|list-results|evaluate)
  board                  Agent state board (register|post|read|wait|snapshot)
  auth                   Credential leases (status|lease|revoke)
`)
}

func newSubFlagSet(name string, cfg *globalConfig) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	registerGlobalFlags(fs, cfg)
	return fs
}

// parseFlexible parses flags appearing either before or after positional arguments.
func parseFlexible(fs *flag.FlagSet, args []string) ([]string, error) {
	flagArgs := make([]string, 0, len(args))
	posArgs := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && arg != "-" {
			flagArgs = append(flagArgs, arg)
			if strings.Contains(arg, "=") {
				continue
			}
			f := fs.Lookup(strings.TrimLeft(arg, "-"))
			if f == nil {
				continue
			}
			if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
				continue
			}
			if i+1 < len(args) {
				i++
				flagArgs = append(flagArgs, args[i])
			}
			continue
		}
		posArgs = append(posArgs, arg)
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, err
	}
	return append(posArgs, fs.Args()...), nil
}

func dispatchSub(name, subList string, args []string, handlers map[string]func([]string) int, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		w, code := stdout, ExitOK
		if len(args) == 0 {
			w, code = stderr, ExitUsageConn
		}
		fmt.Fprintf(w, "Usage: loopctl %s <%s> [flags]\n", name, subList)
		return code
	}
	fn, ok := handlers[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "loopctl %s: unknown subcommand %q (expected %s)\n", name, args[0], subList)
		return ExitUsageConn
	}
	return fn(args[1:])
}

func runSubRPC(
	cfg *globalConfig,
	name, usage, method string,
	args []string,
	bind func(fs *flag.FlagSet),
	build func(pos []string) (map[string]any, error),
	stdout, stderr io.Writer,
) int {
	fs := newSubFlagSet("loopctl "+name, cfg)
	if bind != nil {
		bind(fs)
	}
	pos, err := parseFlexible(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, "Usage:", usage)
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl %s: %v\n", name, err)
		return ExitUsageConn
	}
	params, err := build(pos)
	if err != nil {
		var uErr *UsageError
		if errors.As(err, &uErr) {
			fmt.Fprintf(stderr, "loopctl %s: %s\n", name, uErr.Msg)
			return ExitUsageConn
		}
		return handleError(err, stderr)
	}
	return executeRPC(cfg, method, params, stdout, stderr)
}

func makeClient(cfg *globalConfig) (*Client, error) {
	sock, err := ResolveSocketPath(cfg.socket)
	if err != nil {
		return nil, err
	}
	c := NewClient(sock, cfg.timeout)
	c.AuthToken = ResolveAuthToken(cfg.authToken)
	return c, nil
}

func executeRPC(cfg *globalConfig, method string, params any, stdout, stderr io.Writer) int {
	client, err := makeClient(cfg)
	if err != nil {
		return handleError(err, stderr)
	}
	resp, err := client.Call(context.Background(), method, params)
	if err != nil {
		return handleError(err, stderr)
	}
	return writeResponse(cfg, resp, stdout, stderr)
}

func executeRawRPC(cfg *globalConfig, method string, rawParams json.RawMessage, stdout, stderr io.Writer) int {
	client, err := makeClient(cfg)
	if err != nil {
		return handleError(err, stderr)
	}
	resp, err := client.CallRaw(context.Background(), method, rawParams)
	if err != nil {
		return handleError(err, stderr)
	}
	return writeResponse(cfg, resp, stdout, stderr)
}

func writeResponse(cfg *globalConfig, resp *Response, stdout, stderr io.Writer) int {
	payload := resp.Result
	if cfg.envelope {
		payload = resp.Raw
	}
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = []byte(`{}`)
	}
	return writeJSON(payload, cfg.pretty, stdout, stderr)
}

func writeJSON(payload []byte, pretty bool, stdout, stderr io.Writer) int {
	trimmed := bytes.TrimSpace(payload)
	if pretty {
		var buf bytes.Buffer
		if err := json.Indent(&buf, trimmed, "", "  "); err == nil {
			trimmed = buf.Bytes()
		}
	}
	if _, err := stdout.Write(trimmed); err != nil {
		fmt.Fprintf(stderr, "loopctl: write stdout: %v\n", err)
		return ExitUsageConn
	}
	if _, err := stdout.Write([]byte("\n")); err != nil {
		fmt.Fprintf(stderr, "loopctl: write stdout: %v\n", err)
		return ExitUsageConn
	}
	return ExitOK
}

func handleError(err error, stderr io.Writer) int {
	var rpcErr *RPCError
	if errors.As(err, &rpcErr) {
		_, _ = stderr.Write(rpcErr.JSON())
		_, _ = stderr.Write([]byte("\n"))
		return ExitRPCError
	}
	fmt.Fprintf(stderr, "loopctl: %v\n", err)
	return ExitUsageConn
}

func parseJSONArg(flagName, raw string) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace([]byte(raw))
	if len(trimmed) == 0 {
		return nil, &UsageError{Msg: fmt.Sprintf("--%s must not be empty", flagName)}
	}
	if !json.Valid(trimmed) {
		return nil, &UsageError{Msg: fmt.Sprintf("--%s must be valid JSON", flagName)}
	}
	return json.RawMessage(trimmed), nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func fillPos(pos []string, targets ...*string) error {
	idx := 0
	for _, t := range targets {
		if strings.TrimSpace(*t) == "" && idx < len(pos) {
			*t = pos[idx]
			idx++
		}
	}
	if idx < len(pos) {
		return &UsageError{Msg: "unexpected arguments: " + strings.Join(pos[idx:], " ")}
	}
	return nil
}

func rejectExtraPos(pos []string) error {
	if len(pos) > 0 {
		return &UsageError{Msg: "unexpected arguments: " + strings.Join(pos, " ")}
	}
	return nil
}

func validateEnum(flagName, value string, allowed ...string) error {
	for _, a := range allowed {
		if value == a {
			return nil
		}
	}
	return &UsageError{Msg: fmt.Sprintf("--%s must be one of: %s", flagName, strings.Join(allowed, ", "))}
}

func validateNonNegative(flagName string, opt optInt64) error {
	if opt.set && opt.val < 0 {
		return &UsageError{Msg: fmt.Sprintf("--%s must be >= 0", flagName)}
	}
	return nil
}

func validatePositive(flagName string, opt optInt64) error {
	if opt.set && opt.val <= 0 {
		return &UsageError{Msg: fmt.Sprintf("--%s must be > 0", flagName)}
	}
	return nil
}

func buildWaitSpec(resumeAtMS optInt64, condition, reason, gateID string) (map[string]any, error) {
	if err := validatePositive("resume-at-ms", resumeAtMS); err != nil {
		return nil, err
	}
	ws := map[string]any{}
	if resumeAtMS.set {
		ws["resume_at_ms"] = resumeAtMS.val
	}
	if condition != "" {
		ws["condition"] = condition
	}
	if reason != "" {
		ws["reason"] = reason
	}
	if gateID != "" {
		ws["gate_id"] = gateID
	}
	return ws, nil
}

func resolveWatchClientTimeout(baseTimeout time.Duration, timeoutMS optInt64) time.Duration {
	watchMS := int64(DefaultWatchTimeoutMS)
	if timeoutMS.set {
		watchMS = timeoutMS.val
	}
	if watchMS < 0 {
		watchMS = 0
	}
	if watchMS > 3600000 {
		watchMS = 3600000
	}
	minTimeout := time.Duration(watchMS)*time.Millisecond + WatchClientTimeoutBuffer
	if baseTimeout < minTimeout {
		return minTimeout
	}
	return baseTimeout
}

func runNoArgRPC(cfg *globalConfig, name, method string, args []string, stdout, stderr io.Writer) int {
	return runSubRPC(cfg, name, fmt.Sprintf("loopctl %s [--socket <path>] [--timeout <dur>]", name), method, args, nil, func(pos []string) (map[string]any, error) {
		if len(pos) > 0 {
			return nil, &UsageError{Msg: "unexpected arguments: " + strings.Join(pos, " ")}
		}
		return nil, nil
	}, stdout, stderr)
}

func runRPC(cfg *globalConfig, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newSubFlagSet("loopctl rpc", cfg)
	pos, err := parseFlexible(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, "Usage: loopctl rpc <method> [json-params | -]")
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl rpc: %v\n", err)
		return ExitUsageConn
	}
	if len(pos) < 1 || len(pos) > 2 {
		fmt.Fprintln(stderr, "Usage: loopctl rpc <method> [json-params | -]")
		return ExitUsageConn
	}
	raw := json.RawMessage(`{}`)
	if len(pos) == 2 {
		if pos[1] == "-" {
			b, readErr := io.ReadAll(io.LimitReader(stdin, MaxRequestBytes))
			if readErr != nil {
				fmt.Fprintf(stderr, "loopctl rpc: read stdin: %v\n", readErr)
				return ExitUsageConn
			}
			if len(bytes.TrimSpace(b)) > 0 {
				raw = b
			}
		} else {
			raw = json.RawMessage(pos[1])
		}
	}
	return executeRawRPC(cfg, pos[0], raw, stdout, stderr)
}

// --- daemon start|stop|status ---

func runDaemon(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("daemon", "start|stop|status", args, map[string]func([]string) int{
		"start":  func(a []string) int { return runDaemonStart(cfg, a, stdout, stderr) },
		"stop":   func(a []string) int { return runDaemonStop(cfg, a, stdout, stderr) },
		"status": func(a []string) int { return runDaemonStatus(cfg, a, stdout, stderr) },
	}, stdout, stderr)
}

func resolveDaemonScript(explicit string) (string, error) {
	if v := strings.TrimSpace(explicit); v != "" {
		if _, err := os.Stat(v); err != nil {
			return "", fmt.Errorf("daemon script not found at %s: %w", v, err)
		}
		return v, nil
	}
	if v := strings.TrimSpace(os.Getenv("LOOPD_DAEMON_JS")); v != "" {
		if _, err := os.Stat(v); err != nil {
			return "", fmt.Errorf("LOOPD_DAEMON_JS not found at %s: %w", v, err)
		}
		return v, nil
	}
	candidates := []string{filepath.Join("loopd", "dist", "server", "daemon.js")}
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		candidates = append(candidates,
			filepath.Join(exeDir, "..", "loopd", "dist", "server", "daemon.js"),
			filepath.Join(exeDir, "loopd", "dist", "server", "daemon.js"),
		)
	}
	for _, c := range candidates {
		if abs, err := filepath.Abs(c); err == nil {
			if _, statErr := os.Stat(abs); statErr == nil {
				return abs, nil
			}
		}
	}
	return "", errors.New("could not locate loopd/dist/server/daemon.js (build with 'make build-loopd' or pass --daemon-script)")
}

func runDaemonStart(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	fs := newSubFlagSet("loopctl daemon start", cfg)
	var dbFlag, scriptFlag, nodeFlag, logFlag, authModeFlag, adminTokenFlag, syncFlag string
	var flushMS, maxBatch, sweepIntervalMS optInt64
	bindFlags(fs, &dbFlag, "db", &scriptFlag, "daemon-script", &nodeFlag, "node", &logFlag, "log", &authModeFlag, "auth-mode", &adminTokenFlag, "admin-token", &syncFlag, "sync", &flushMS, "flush-ms", &maxBatch, "max-batch", &sweepIntervalMS, "sweep-interval-ms")

	pos, err := parseFlexible(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, "Usage: loopctl daemon start [--socket <path>] [--db <path>] [--daemon-script <path>] [--node <bin>] [--auth-mode trusted_local|enforce] [--admin-token <hex>] [--sync normal|full] [--flush-ms <n>] [--max-batch <n>] [--sweep-interval-ms <n>] [--log <path>]")
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl daemon start: %v\n", err)
		return ExitUsageConn
	}
	if len(pos) > 0 {
		fmt.Fprintf(stderr, "loopctl daemon start: unexpected arguments: %s\n", strings.Join(pos, " "))
		return ExitUsageConn
	}
	if err := validateNonNegative("sweep-interval-ms", sweepIntervalMS); err != nil {
		fmt.Fprintf(stderr, "loopctl daemon start: %v\n", err)
		return ExitUsageConn
	}
	if authModeFlag != "" {
		if err := validateEnum("auth-mode", authModeFlag, "trusted_local", "enforce"); err != nil {
			fmt.Fprintf(stderr, "loopctl daemon start: %v\n", err)
			return ExitUsageConn
		}
	}
	if syncFlag != "" {
		if err := validateEnum("sync", syncFlag, "normal", "full"); err != nil {
			fmt.Fprintf(stderr, "loopctl daemon start: %v\n", err)
			return ExitUsageConn
		}
	}

	sockPath, err := ResolveSocketPath(cfg.socket)
	if err != nil {
		return handleError(err, stderr)
	}
	dbPath, err := ResolveDBPath(dbFlag)
	if err != nil {
		return handleError(err, stderr)
	}

	// Idempotent: if daemon is already healthy on socket, report running immediately.
	if resp, probeErr := NewClient(sockPath, 250*time.Millisecond).Call(context.Background(), "system.health", nil); probeErr == nil && resp.OK {
		out, _ := json.Marshal(map[string]any{
			"status":          "running",
			"already_running": true,
			"socket":          sockPath,
			"health":          json.RawMessage(resp.Result),
		})
		return writeJSON(out, cfg.pretty, stdout, stderr)
	}

	scriptPath, err := resolveDaemonScript(scriptFlag)
	if err != nil {
		fmt.Fprintf(stderr, "loopctl daemon start: %v\n", err)
		return ExitUsageConn
	}

	nodeBin := firstNonEmpty(nodeFlag, os.Getenv("LOOPD_NODE_BIN"), "node")
	nodeResolved, err := exec.LookPath(nodeBin)
	if err != nil {
		fmt.Fprintf(stderr, "loopctl daemon start: node binary %q not found: %v\n", nodeBin, err)
		return ExitUsageConn
	}

	for _, dir := range []string{filepath.Dir(sockPath), filepath.Dir(dbPath)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			fmt.Fprintf(stderr, "loopctl daemon start: mkdir %s: %v\n", dir, err)
			return ExitUsageConn
		}
	}

	daemonArgs := []string{scriptPath, "--socket", sockPath, "--db", dbPath}
	if authModeFlag != "" {
		daemonArgs = append(daemonArgs, "--auth-mode", authModeFlag)
	}
	if adminTokenFlag != "" {
		daemonArgs = append(daemonArgs, "--admin-token", adminTokenFlag)
	}
	if syncFlag != "" {
		daemonArgs = append(daemonArgs, "--sync", syncFlag)
	}
	if flushMS.set {
		daemonArgs = append(daemonArgs, "--flush-ms", strconv.FormatInt(flushMS.val, 10))
	}
	if maxBatch.set {
		daemonArgs = append(daemonArgs, "--max-batch", strconv.FormatInt(maxBatch.val, 10))
	}
	if sweepIntervalMS.set {
		daemonArgs = append(daemonArgs, "--sweep-interval-ms", strconv.FormatInt(sweepIntervalMS.val, 10))
	}

	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		fmt.Fprintf(stderr, "loopctl daemon start: open %s: %v\n", os.DevNull, err)
		return ExitUsageConn
	}
	defer devNull.Close()

	outFile := devNull
	if strings.TrimSpace(logFlag) != "" {
		if err := os.MkdirAll(filepath.Dir(logFlag), 0o700); err != nil {
			fmt.Fprintf(stderr, "loopctl daemon start: mkdir log dir: %v\n", err)
			return ExitUsageConn
		}
		openedLog, openErr := os.OpenFile(logFlag, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if openErr != nil {
			fmt.Fprintf(stderr, "loopctl daemon start: open log file: %v\n", openErr)
			return ExitUsageConn
		}
		defer openedLog.Close()
		outFile = openedLog
	}

	cmd := exec.Command(nodeResolved, daemonArgs...)
	cmd.Stdin = devNull
	cmd.Stdout = outFile
	cmd.Stderr = outFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(stderr, "loopctl daemon start: spawn failed: %v\n", err)
		return ExitUsageConn
	}

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	deadline := time.Now().Add(cfg.timeout)
	delay := 15 * time.Millisecond
	for {
		select {
		case exitErr := <-waitCh:
			fmt.Fprintf(stderr, "loopctl daemon start: daemon exited prematurely (pid %d): %v\n", cmd.Process.Pid, exitErr)
			return ExitUsageConn
		default:
		}

		rem := time.Until(deadline)
		if rem <= 0 {
			_ = cmd.Process.Kill()
			fmt.Fprintf(stderr, "loopctl daemon start: timed out after %s waiting for %s\n", cfg.timeout, sockPath)
			return ExitUsageConn
		}

		probeTimeout := min(250*time.Millisecond, rem)
		if resp, callErr := NewClient(sockPath, probeTimeout).Call(context.Background(), "system.health", nil); callErr == nil && resp.OK {
			out, _ := json.Marshal(map[string]any{
				"status": "started",
				"pid":    cmd.Process.Pid,
				"socket": sockPath,
				"db":     dbPath,
				"health": json.RawMessage(resp.Result),
			})
			return writeJSON(out, cfg.pretty, stdout, stderr)
		}

		select {
		case exitErr := <-waitCh:
			fmt.Fprintf(stderr, "loopctl daemon start: daemon exited prematurely (pid %d): %v\n", cmd.Process.Pid, exitErr)
			return ExitUsageConn
		case <-time.After(min(delay, rem)):
		}
		if delay < 50*time.Millisecond {
			delay += 10 * time.Millisecond
		}
	}
}

func runDaemonStop(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	fs := newSubFlagSet("loopctl daemon stop", cfg)
	pos, err := parseFlexible(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, "Usage: loopctl daemon stop [--socket <path>] [--timeout <dur>]")
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl daemon stop: %v\n", err)
		return ExitUsageConn
	}
	if len(pos) > 0 {
		fmt.Fprintf(stderr, "loopctl daemon stop: unexpected arguments: %s\n", strings.Join(pos, " "))
		return ExitUsageConn
	}

	client, err := makeClient(cfg)
	if err != nil {
		return handleError(err, stderr)
	}
	sockPath := client.SocketPath
	resp, err := client.Call(context.Background(), "system.shutdown", nil)
	if err != nil {
		return handleError(err, stderr)
	}

	waitLim := min(cfg.timeout, 2*time.Second)
	for deadline := time.Now().Add(waitLim); time.Now().Before(deadline); {
		if _, statErr := os.Stat(sockPath); errors.Is(statErr, os.ErrNotExist) {
			break
		}
		if _, probeErr := NewClient(sockPath, 100*time.Millisecond).Call(context.Background(), "system.health", nil); probeErr != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	return writeResponse(cfg, resp, stdout, stderr)
}

func runDaemonStatus(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	fs := newSubFlagSet("loopctl daemon status", cfg)
	pos, err := parseFlexible(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, "Usage: loopctl daemon status [--socket <path>] [--timeout <dur>]")
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl daemon status: %v\n", err)
		return ExitUsageConn
	}
	if len(pos) > 0 {
		fmt.Fprintf(stderr, "loopctl daemon status: unexpected arguments: %s\n", strings.Join(pos, " "))
		return ExitUsageConn
	}

	client, err := makeClient(cfg)
	if err != nil {
		return handleError(err, stderr)
	}
	sockPath := client.SocketPath
	resp, err := client.Call(context.Background(), "system.health", nil)
	if err != nil {
		var rpcErr *RPCError
		if errors.As(err, &rpcErr) {
			return handleError(err, stderr)
		}
		msg, _ := json.Marshal(map[string]any{
			"status": "stopped",
			"socket": sockPath,
			"error":  err.Error(),
		})
		_, _ = stderr.Write(append(msg, '\n'))
		return ExitUsageConn
	}
	return writeResponse(cfg, resp, stdout, stderr)
}

// --- goal create|get|list|transition ---

func runGoal(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("goal", "create|get|list|transition", args, map[string]func([]string) int{
		"create": func(a []string) int {
			var id, title, specStr, circuitBreakerAction string
			var maxNoProgressTurns optInt64
			return runSubRPC(cfg, "goal create", "loopctl goal create [--id <id>] --title <title> [--spec <json>] [--max-no-progress-turns <n>] [--circuit-breaker-action waiting_human|paused|failed]", "goal.create", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &title, "title", &specStr, "spec", &maxNoProgressTurns, "max-no-progress-turns", &circuitBreakerAction, "circuit-breaker-action")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &title); err != nil {
						return nil, err
					}
					if strings.TrimSpace(title) == "" {
						return nil, &UsageError{Msg: "--title (or positional title) is required"}
					}
					if err := validateNonNegative("max-no-progress-turns", maxNoProgressTurns); err != nil {
						return nil, err
					}
					p := map[string]any{"title": title}
					setOpts(p, "id", id, "max_no_progress_turns", maxNoProgressTurns)
					if circuitBreakerAction != "" {
						if err := validateEnum("circuit-breaker-action", circuitBreakerAction, "waiting_human", "paused", "failed"); err != nil {
							return nil, err
						}
						specObj := map[string]any{}
						if specStr != "" {
							raw, err := parseJSONArg("spec", specStr)
							if err != nil {
								return nil, err
							}
							if err := json.Unmarshal(raw, &specObj); err != nil {
								return nil, &UsageError{Msg: "--spec must be a JSON object"}
							}
							if specObj == nil {
								specObj = map[string]any{}
							}
						}
						specObj["circuit_breaker_action"] = circuitBreakerAction
						p["spec"] = specObj
					} else if specStr != "" {
						raw, err := parseJSONArg("spec", specStr)
						if err != nil {
							return nil, err
						}
						p["spec"] = raw
					}
					return p, nil
				}, stdout, stderr)
		},
		"get": func(a []string) int {
			var id string
			return runSubRPC(cfg, "goal get", "loopctl goal get <id>", "goal.get", a,
				func(fs *flag.FlagSet) { bindFlags(fs, &id, "id") },
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id); err != nil {
						return nil, err
					}
					if id == "" {
						return nil, &UsageError{Msg: "goal id is required"}
					}
					return map[string]any{"id": id}, nil
				}, stdout, stderr)
		},
		"list": func(a []string) int {
			var status string
			var limit, offset optInt64
			return runSubRPC(cfg, "goal list", "loopctl goal list [--status <status>] [--limit <n>] [--offset <n>]", "goal.list", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &status, "status", &limit, "limit", &offset, "offset")
				},
				func(pos []string) (map[string]any, error) {
					if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					p := map[string]any{}
					setOpts(p, "status", status, "limit", limit, "offset", offset)
					return p, nil
				}, stdout, stderr)
		},
		"transition": func(a []string) int {
			var id, toStatus, reason, condition, gateID, expectedBaseSHA, expectedSubjectSHA, candidateStr string
			var expectedVersion, resumeAtMS, ifLedgerSeq optInt64
			return runSubRPC(cfg, "goal transition", "loopctl goal transition <id> <status> [--expected-version <n>] [--reason <text>] [--resume-at-ms <n>] [--condition <str>] [--gate-id <id>] [--expected-base-sha <sha>] [--expected-subject-sha <sha>] [--candidate <json>] [--if-ledger-seq <n>]", "goal.transition", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &toStatus, "to,status", &reason, "reason", &expectedVersion, "expected-version", &resumeAtMS, "resume-at-ms", &condition, "condition", &gateID, "gate-id,gate", &expectedBaseSHA, "expected-base-sha", &expectedSubjectSHA, "expected-subject-sha", &candidateStr, "candidate", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id, &toStatus); err != nil {
						return nil, err
					}
					if id == "" || toStatus == "" {
						return nil, &UsageError{Msg: "goal id and target status (--to/--status) are required"}
					}
					if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
						return nil, err
					}
					waitSpec, err := buildWaitSpec(resumeAtMS, condition, "", gateID)
					if err != nil {
						return nil, err
					}
					p := map[string]any{"id": id, "to_status": toStatus}
					setOpts(p, "expected_version", expectedVersion, "reason", reason)
					if len(waitSpec) > 0 || ((toStatus == "waiting_external" || toStatus == "waiting_human") && reason != "") {
						if reason != "" {
							waitSpec["reason"] = reason
						}
						p["wait_spec"] = waitSpec
					}
					setTrims(p, "expected_base_sha", expectedBaseSHA, "expected_subject_sha", expectedSubjectSHA)
					if err := setJSON(p, "candidate", "candidate", candidateStr); err != nil {
						return nil, err
					}
					setOpts(p, "if_ledger_seq", ifLedgerSeq)
					return p, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- task add|get|list|claim|complete|fail|supersede|wait|requeue ---

func runTask(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("task", "add|get|list|claim|complete|fail|supersede|wait|requeue", args, map[string]func([]string) int{
		"add": func(a []string) int {
			var id, goalID, title, payloadStr, role string
			var deps, tags stringList
			var maxAttempts, notBeforeMS, ifLedgerSeq optInt64
			return runSubRPC(cfg, "task add", "loopctl task add --goal <goal_id> --title <title> [--id <id>] [--depends-on <ids>] [--payload <json>] [--role <role>] [--tags <t1,t2>] [--max-attempts <n>] [--not-before-ms <n>] [--if-ledger-seq <n>]", "task.add", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &goalID, "goal,goal-id", &title, "title", &payloadStr, "payload", &deps, "depends-on", &role, "role", &tags, "tags", &tags, "tag", &maxAttempts, "max-attempts", &notBeforeMS, "not-before-ms", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID, &title); err != nil {
						return nil, err
					}
					if goalID == "" || title == "" {
						return nil, &UsageError{Msg: "--goal and --title are required"}
					}
					if err := cmp.Or(validatePositive("max-attempts", maxAttempts), validateNonNegative("not-before-ms", notBeforeMS), validateNonNegative("if-ledger-seq", ifLedgerSeq)); err != nil {
						return nil, err
					}
					p := map[string]any{"goal_id": goalID, "title": title}
					setOpts(p, "id", id, "depends_on", []string(deps))
					if err := setJSON(p, "payload", "payload", payloadStr); err != nil {
						return nil, err
					}
					setTrims(p, "role", role)
					setOpts(p, "tags", []string(tags), "max_attempts", maxAttempts, "not_before_ms", notBeforeMS, "if_ledger_seq", ifLedgerSeq)
					return p, nil
				}, stdout, stderr)
		},
		"get": func(a []string) int {
			var id string
			return runSubRPC(cfg, "task get", "loopctl task get <id>", "task.get", a,
				func(fs *flag.FlagSet) { bindFlags(fs, &id, "id") },
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id); err != nil {
						return nil, err
					}
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					return map[string]any{"id": id}, nil
				}, stdout, stderr)
		},
		"list": func(a []string) int {
			var goalID, status, owner, role, tag string
			var limit optInt64
			var readyOnly optBool
			return runSubRPC(cfg, "task list", "loopctl task list [--goal <goal_id>] [--status <status>] [--owner <owner>] [--role <role>] [--tag <tag>] [--ready-only] [--limit <n>]", "task.list", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &status, "status", &owner, "owner", &role, "role", &tag, "tag", &readyOnly, "ready-only", &limit, "limit")
				},
				func(pos []string) (map[string]any, error) {
					if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					p := map[string]any{}
					setOpts(p, "goal_id", goalID, "status", status, "owner", owner)
					setTrims(p, "role", role, "tag", tag)
					setOpts(p, "ready_only", readyOnly, "limit", limit)
					return p, nil
				}, stdout, stderr)
		},
		"claim": func(a []string) int {
			var id, owner, role string
			var fencingToken, expectedVersion, ifLedgerSeq optInt64
			return runSubRPC(cfg, "task claim", "loopctl task claim <id> --owner <owner> [--role <role>] [--fencing-token <n>] [--expected-version <n>] [--if-ledger-seq <n>]", "task.claim", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &owner, "owner", &role, "role", &fencingToken, "fencing-token,token", &expectedVersion, "expected-version", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id, &owner); err != nil {
						return nil, err
					}
					if id == "" || owner == "" {
						return nil, &UsageError{Msg: "task id and --owner are required"}
					}
					if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
						return nil, err
					}
					p := map[string]any{"id": id, "owner": owner}
					setTrims(p, "role", role)
					setOpts(p, "fencing_token", fencingToken, "expected_version", expectedVersion, "if_ledger_seq", ifLedgerSeq)
					return p, nil
				}, stdout, stderr)
		},
		"complete": func(a []string) int {
			var id, owner, resultStr, candidateStr, effectID string
			var fencingToken, expectedVersion, ifLedgerSeq optInt64
			return runSubRPC(cfg, "task complete", "loopctl task complete <id> [--owner <owner>] [--fencing-token <n>] [--expected-version <n>] [--if-ledger-seq <n>] [--effect-id <id>] [--result <json>] [--candidate <json>]", "task.complete", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &owner, "owner", &resultStr, "result", &candidateStr, "candidate", &effectID, "effect-id", &fencingToken, "fencing-token,token", &expectedVersion, "expected-version", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id); err != nil {
						return nil, err
					}
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
						return nil, err
					}
					p := map[string]any{"id": id}
					setOpts(p, "owner", owner, "effect_id", effectID, "fencing_token", fencingToken, "expected_version", expectedVersion, "if_ledger_seq", ifLedgerSeq)
					if err := cmp.Or(setJSON(p, "result", "result", resultStr), setJSON(p, "candidate", "candidate", candidateStr)); err != nil {
						return nil, err
					}
					return p, nil
				}, stdout, stderr)
		},
		"fail": func(a []string) int {
			var id, owner, errVal, failureClass, effectID string
			var fencingToken, expectedVersion, delayMS, notBeforeMS, ifLedgerSeq optInt64
			var autoRequeue optBool
			return runSubRPC(cfg, "task fail", "loopctl task fail <id> [--owner <owner>] [--error <text|json>] [--failure-class <class>] [--effect-id <id>] [--auto-requeue] [--delay-ms <n>] [--fencing-token <n>] [--expected-version <n>] [--if-ledger-seq <n>]", "task.fail", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &owner, "owner", &errVal, "error,reason", &failureClass, "failure-class", &effectID, "effect-id", &autoRequeue, "auto-requeue", &delayMS, "delay-ms", &notBeforeMS, "not-before-ms", &fencingToken, "fencing-token,token", &expectedVersion, "expected-version", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id); err != nil {
						return nil, err
					}
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					if failureClass != "" {
						if err := validateEnum("failure-class", failureClass,
							"retryable", "fatal", "outcome_unknown",
							"preserve_failed", "lease_lost", "subject_unresolved", "subject_mismatch",
							"artifact_invalid", "invalid_verdict", "review_rejected", "review_exec_failed",
							"task_timeout", "task_wait", "task_requeue", "task_fail", "lease_expired",
							"begin_rejected", "admit_rejected", "spend_rejected", "settle_rejected",
							"verification_rejected", "rpc_outcome_unknown"); err != nil {
							return nil, err
						}
					}
					if err := cmp.Or(validateNonNegative("delay-ms", delayMS), validateNonNegative("not-before-ms", notBeforeMS), validateNonNegative("if-ledger-seq", ifLedgerSeq)); err != nil {
						return nil, err
					}
					p := map[string]any{"id": id}
					setOpts(p, "owner", owner, "effect_id", effectID)
					if errVal != "" {
						trimmed := strings.TrimSpace(errVal)
						if (strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[")) && json.Valid([]byte(trimmed)) {
							p["error"] = json.RawMessage(trimmed)
						} else {
							p["error"] = errVal
						}
					}
					setOpts(p, "failure_class", failureClass, "auto_requeue", autoRequeue, "delay_ms", delayMS, "not_before_ms", notBeforeMS, "fencing_token", fencingToken, "expected_version", expectedVersion, "if_ledger_seq", ifLedgerSeq)
					return p, nil
				}, stdout, stderr)
		},
		"supersede": func(a []string) int {
			var id, newTaskID, title, payloadStr string
			var deps stringList
			var fencingToken, expectedVersion, ifLedgerSeq optInt64
			return runSubRPC(cfg, "task supersede", "loopctl task supersede <id> [--new-task-id <id>] [--title <title>] [--depends-on <ids>] [--payload <json>] [--fencing-token <n>] [--expected-version <n>] [--if-ledger-seq <n>]", "task.supersede", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &newTaskID, "new-task-id,by,superseded-by", &title, "title", &payloadStr, "payload", &deps, "depends-on", &fencingToken, "fencing-token,token", &expectedVersion, "expected-version", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id, &newTaskID); err != nil {
						return nil, err
					}
					if id == "" || (newTaskID == "" && title == "") {
						return nil, &UsageError{Msg: "task id and --new-task-id/--by (or --title) are required"}
					}
					if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
						return nil, err
					}
					p := map[string]any{"id": id}
					setOpts(p, "new_task_id", newTaskID, "title", title, "depends_on", []string(deps))
					if err := setJSON(p, "payload", "payload", payloadStr); err != nil {
						return nil, err
					}
					setOpts(p, "fencing_token", fencingToken, "expected_version", expectedVersion, "if_ledger_seq", ifLedgerSeq)
					return p, nil
				}, stdout, stderr)
		},
		"wait": func(a []string) int {
			var id, status, condition, reason, gateID, owner string
			var resumeAtMS, fencingToken, expectedVersion, ifLedgerSeq optInt64
			var keepLease optBool
			return runSubRPC(cfg, "task wait", "loopctl task wait <id> --status waiting_external|waiting_human [--resume-at-ms <n>] [--condition <str>] [--reason <str>] [--gate-id <id>] [--owner <str>] [--fencing-token <n>] [--expected-version <n>] [--if-ledger-seq <n>] [--keep-lease]", "task.wait", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &status, "status", &resumeAtMS, "resume-at-ms", &condition, "condition", &reason, "reason", &gateID, "gate-id,gate", &owner, "owner", &fencingToken, "fencing-token,token", &expectedVersion, "expected-version", &ifLedgerSeq, "if-ledger-seq", &keepLease, "keep-lease")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id); err != nil {
						return nil, err
					}
					if id == "" || status == "" {
						return nil, &UsageError{Msg: "task id and --status (waiting_external|waiting_human) are required"}
					}
					if err := cmp.Or(validateEnum("status", status, "waiting_external", "waiting_human"), validateNonNegative("if-ledger-seq", ifLedgerSeq)); err != nil {
						return nil, err
					}
					waitSpec, err := buildWaitSpec(resumeAtMS, condition, reason, gateID)
					if err != nil {
						return nil, err
					}
					p := map[string]any{"id": id, "status": status}
					if len(waitSpec) > 0 {
						p["wait_spec"] = waitSpec
					}
					setOpts(p, "owner", owner, "fencing_token", fencingToken, "expected_version", expectedVersion, "if_ledger_seq", ifLedgerSeq)
					if keepLease.set {
						p["release_lease"] = !keepLease.val
					}
					return p, nil
				}, stdout, stderr)
		},
		"requeue": func(a []string) int {
			var id, reason, owner string
			var notBeforeMS, delayMS, fencingToken, expectedVersion, ifLedgerSeq optInt64
			var handover, resetAttempts, force optBool
			return runSubRPC(cfg, "task requeue", "loopctl task requeue <id> [--not-before-ms <n>] [--delay-ms <n>] [--reason <str>] [--owner <str>] [--fencing-token <n>] [--expected-version <n>] [--if-ledger-seq <n>] [--handover] [--reset-attempts] [--force]", "task.requeue", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &notBeforeMS, "not-before-ms", &delayMS, "delay-ms", &reason, "reason", &owner, "owner", &fencingToken, "fencing-token,token", &expectedVersion, "expected-version", &ifLedgerSeq, "if-ledger-seq", &handover, "handover", &resetAttempts, "reset-attempts", &force, "force")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &id); err != nil {
						return nil, err
					}
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					if err := cmp.Or(validateNonNegative("not-before-ms", notBeforeMS), validateNonNegative("delay-ms", delayMS), validateNonNegative("if-ledger-seq", ifLedgerSeq)); err != nil {
						return nil, err
					}
					p := map[string]any{"id": id}
					setOpts(p, "not_before_ms", notBeforeMS, "delay_ms", delayMS, "reason", reason, "owner", owner, "fencing_token", fencingToken, "expected_version", expectedVersion, "if_ledger_seq", ifLedgerSeq, "handover", handover, "reset_attempts", resetAttempts, "force", force)
					return p, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- lease acquire|renew|release|sweep ---

func resolveTTL(ttlMS optInt64, ttlDur time.Duration) int64 {
	if ttlMS.set {
		return ttlMS.val
	}
	if ttlDur > 0 {
		return ttlDur.Milliseconds()
	}
	return 30000
}

func runLease(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	sweepFn := func(a []string) int {
		var nowMS, backoffMS, limit optInt64
		return runSubRPC(cfg, "lease sweep", "loopctl lease sweep [--now-ms <ms>] [--backoff-ms <ms>] [--limit <n>]", "lease.sweep_expired", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &nowMS, "now-ms", &backoffMS, "backoff-ms", &limit, "limit")
			},
			func(pos []string) (map[string]any, error) {
				if err := rejectExtraPos(pos); err != nil {
					return nil, err
				}
				if err := validateNonNegative("backoff-ms", backoffMS); err != nil {
					return nil, err
				}
				p := map[string]any{}
				setOpts(p, "now_ms", nowMS, "backoff_ms", backoffMS, "limit", limit)
				return p, nil
			}, stdout, stderr)
	}

	return dispatchSub("lease", "acquire|renew|release|sweep", args, map[string]func([]string) int{
		"acquire": func(a []string) int {
			var resourceKey, owner string
			var ttlMS optInt64
			var ttlDur time.Duration
			return runSubRPC(cfg, "lease acquire", "loopctl lease acquire <resource_key> --owner <owner> [--ttl-ms <ms> | --ttl <dur>]", "lease.acquire", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &resourceKey, "resource,key,resource-key", &owner, "owner", &ttlMS, "ttl-ms")
					fs.DurationVar(&ttlDur, "ttl", 0, "TTL duration")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &resourceKey, &owner); err != nil {
						return nil, err
					}
					if resourceKey == "" || owner == "" {
						return nil, &UsageError{Msg: "resource key and --owner are required"}
					}
					return map[string]any{
						"resource_key": resourceKey,
						"owner":        owner,
						"ttl_ms":       resolveTTL(ttlMS, ttlDur),
					}, nil
				}, stdout, stderr)
		},
		"renew": func(a []string) int {
			var resourceKey, owner string
			var fencingToken, ttlMS optInt64
			var ttlDur time.Duration
			return runSubRPC(cfg, "lease renew", "loopctl lease renew <resource_key> --owner <owner> --fencing-token <n> [--ttl-ms <ms> | --ttl <dur>]", "lease.renew", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &resourceKey, "resource,key,resource-key", &owner, "owner", &fencingToken, "fencing-token,token", &ttlMS, "ttl-ms")
					fs.DurationVar(&ttlDur, "ttl", 0, "TTL duration")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &resourceKey); err != nil {
						return nil, err
					}
					if resourceKey == "" || owner == "" || !fencingToken.set {
						return nil, &UsageError{Msg: "resource key, --owner, and --fencing-token are required"}
					}
					return map[string]any{
						"resource_key":  resourceKey,
						"owner":         owner,
						"fencing_token": fencingToken.val,
						"ttl_ms":        resolveTTL(ttlMS, ttlDur),
					}, nil
				}, stdout, stderr)
		},
		"release": func(a []string) int {
			var resourceKey, owner string
			var fencingToken optInt64
			return runSubRPC(cfg, "lease release", "loopctl lease release <resource_key> --owner <owner> --fencing-token <n>", "lease.release", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &resourceKey, "resource,key,resource-key", &owner, "owner", &fencingToken, "fencing-token,token")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &resourceKey); err != nil {
						return nil, err
					}
					if resourceKey == "" || owner == "" || !fencingToken.set {
						return nil, &UsageError{Msg: "resource key, --owner, and --fencing-token are required"}
					}
					return map[string]any{
						"resource_key":  resourceKey,
						"owner":         owner,
						"fencing_token": fencingToken.val,
					}, nil
				}, stdout, stderr)
		},
		"sweep":         sweepFn,
		"sweep_expired": sweepFn,
	}, stdout, stderr)
}

// --- turn begin|event|settle|recover|ledger|watch ---

func runTurn(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	eventFn := func(a []string) int {
		var goalID, turnID, kind, payloadStr, probeStr string
		return runSubRPC(cfg, "turn event", "loopctl turn event --goal <goal_id> [--turn <turn_id>] --kind <kind> [--payload <json>] [--progress-probe <json>]", "turn.record_event", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &goalID, "goal,goal-id", &turnID, "turn,turn-id", &kind, "kind", &payloadStr, "payload", &probeStr, "progress-probe")
			},
			func(pos []string) (map[string]any, error) {
				posIdx := 0
				if turnID == "" && goalID == "" && posIdx < len(pos) {
					turnID = pos[posIdx]
					posIdx++
				}
				if kind == "" && posIdx < len(pos) {
					kind = pos[posIdx]
					posIdx++
				}
				if posIdx < len(pos) {
					return nil, &UsageError{Msg: "unexpected arguments: " + strings.Join(pos[posIdx:], " ")}
				}
				if (turnID == "" && goalID == "") || kind == "" {
					return nil, &UsageError{Msg: "(--goal or --turn) and --kind are required"}
				}
				payload := json.RawMessage(`{}`)
				if payloadStr != "" {
					raw, err := parseJSONArg("payload", payloadStr)
					if err != nil {
						return nil, err
					}
					payload = raw
				}
				p := map[string]any{"kind": kind, "payload": payload}
				setOpts(p, "goal_id", goalID, "turn_id", turnID)
				if err := setJSON(p, "progress_probe", "progress-probe", probeStr); err != nil {
					return nil, err
				}
				return p, nil
			}, stdout, stderr)
	}

	return dispatchSub("turn", "begin|event|settle|recover|ledger|watch", args, map[string]func([]string) int{
		"begin": func(a []string) int {
			var id, goalID, taskID, agentID, effectID string
			var ifLedgerSeq optInt64
			return runSubRPC(cfg, "turn begin", "loopctl turn begin --goal <goal_id> --agent <agent_id> [--task <task_id>] [--id <id>] [--effect-id <id>] [--if-ledger-seq <n>]", "turn.begin", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &id, "id", &goalID, "goal,goal-id", &taskID, "task,task-id", &agentID, "agent,agent-id", &effectID, "effect-id", &ifLedgerSeq, "if-ledger-seq")
				},
				func(pos []string) (map[string]any, error) {
					if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					if goalID == "" || agentID == "" {
						return nil, &UsageError{Msg: "--goal and --agent are required"}
					}
					if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
						return nil, err
					}
					p := map[string]any{"goal_id": goalID, "agent_id": agentID}
					setOpts(p, "id", id, "task_id", taskID, "effect_id", effectID, "if_ledger_seq", ifLedgerSeq)
					return p, nil
				}, stdout, stderr)
		},
		"event":        eventFn,
		"record_event": eventFn,
		"settle": func(a []string) int {
			var turnID, effectID, status, failureClass, resultStr, worktreePath string
			var fencingToken, ifLedgerSeq optInt64
			var lateOutcome, noProgress optBool
			return runSubRPC(cfg, "turn settle", "loopctl turn settle --turn <turn_id> --effect-id <id> [--status completed|failed|canceled|handover|outcome_unknown] [--failure-class <class>] [--worktree-path <path>] [--late-outcome] [--no-progress] [--fencing-token <n>] [--if-ledger-seq <n>] [--result <json>]", "turn.settle", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &turnID, "turn,turn-id,id", &effectID, "effect-id")
					fs.StringVar(&status, "status", "completed", "Settlement status")
					bindFlags(fs, &failureClass, "failure-class", &worktreePath, "worktree-path", &lateOutcome, "late-outcome", &noProgress, "no-progress", &fencingToken, "fencing-token,token", &ifLedgerSeq, "if-ledger-seq", &resultStr, "result")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &turnID); err != nil {
						return nil, err
					}
					if turnID == "" || effectID == "" {
						return nil, &UsageError{Msg: "--turn and --effect-id are required"}
					}
					if failureClass != "" {
						if err := validateEnum("failure-class", failureClass,
							"retryable", "fatal", "outcome_unknown",
							"preserve_failed", "lease_lost", "subject_unresolved", "subject_mismatch",
							"artifact_invalid", "invalid_verdict", "review_rejected", "review_exec_failed",
							"task_timeout", "task_wait", "task_requeue", "task_fail", "lease_expired",
							"begin_rejected", "admit_rejected", "spend_rejected", "settle_rejected",
							"verification_rejected", "rpc_outcome_unknown"); err != nil {
							return nil, err
						}
					}
					if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
						return nil, err
					}
					p := map[string]any{"turn_id": turnID, "effect_id": effectID, "status": status}
					setOpts(p, "failure_class", failureClass, "worktree_path", worktreePath, "late_outcome", lateOutcome)
					if noProgress.set {
						p["progress"] = !noProgress.val
					}
					setOpts(p, "fencing_token", fencingToken, "if_ledger_seq", ifLedgerSeq)
					if err := setJSON(p, "result", "result", resultStr); err != nil {
						return nil, err
					}
					return p, nil
				}, stdout, stderr)
		},
		"recover": func(a []string) int {
			var goalID, agentID string
			var staleBeforeMS optInt64
			return runSubRPC(cfg, "turn recover", "loopctl turn recover [--goal <goal_id>] [--agent <agent_id>] [--stale-before-ms <ms>]", "turn.recover", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &agentID, "agent,agent-id", &staleBeforeMS, "stale-before-ms")
				},
				func(pos []string) (map[string]any, error) {
					if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					p := map[string]any{}
					setOpts(p, "goal_id", goalID, "agent_id", agentID, "stale_before_ms", staleBeforeMS)
					return p, nil
				}, stdout, stderr)
		},
		"ledger": func(a []string) int {
			var goalID, turnID string
			var afterSeq, limit optInt64
			return runSubRPC(cfg, "turn ledger", "loopctl turn ledger [--goal <goal_id>] [--turn <turn_id>] [--after-seq <n>] [--limit <n>]", "turn.ledger", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &turnID, "turn,turn-id", &afterSeq, "after-seq", &limit, "limit")
				},
				func(pos []string) (map[string]any, error) {
					if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					p := map[string]any{}
					setOpts(p, "goal_id", goalID, "turn_id", turnID, "after_seq", afterSeq, "limit", limit)
					return p, nil
				}, stdout, stderr)
		},
		"watch": func(a []string) int {
			callCfg := *cfg
			var goalID string
			var afterSeq, timeoutMS, limit optInt64
			var kinds stringList

			fs := newSubFlagSet("loopctl turn watch", &callCfg)
			bindFlags(fs, &goalID, "goal,goal-id", &afterSeq, "after-seq", &timeoutMS, "timeout-ms", &kinds, "kinds", &limit, "limit")

			pos, err := parseFlexible(fs, a)
			if err != nil {
				if errors.Is(err, flag.ErrHelp) {
					fmt.Fprintln(stdout, "Usage: loopctl turn watch [--goal <id>] [--after-seq <n>] [--timeout-ms <n>] [--kinds <k1,k2>] [--limit <n>]")
					return ExitOK
				}
				fmt.Fprintf(stderr, "loopctl turn watch: %v\n", err)
				return ExitUsageConn
			}
			if err := fillPos(pos, &goalID); err != nil {
				fmt.Fprintf(stderr, "loopctl turn watch: %v\n", err)
				return ExitUsageConn
			}
			if err := validateNonNegative("after-seq", afterSeq); err != nil {
				fmt.Fprintf(stderr, "loopctl turn watch: %v\n", err)
				return ExitUsageConn
			}
			if err := validateNonNegative("timeout-ms", timeoutMS); err != nil {
				fmt.Fprintf(stderr, "loopctl turn watch: %v\n", err)
				return ExitUsageConn
			}
			if err := validatePositive("limit", limit); err != nil {
				fmt.Fprintf(stderr, "loopctl turn watch: %v\n", err)
				return ExitUsageConn
			}

			afterVal := int64(0)
			if afterSeq.set {
				afterVal = afterSeq.val
			}
			p := map[string]any{"after_seq": afterVal}
			setOpts(p, "goal_id", goalID, "timeout_ms", timeoutMS, "kinds", []string(kinds), "limit", limit)

			callCfg.timeout = resolveWatchClientTimeout(callCfg.timeout, timeoutMS)
			return executeRPC(&callCfg, "turn.watch", p, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- budget configure|admit|spend|void|release|status ---

func runBudget(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("budget", "configure|admit|spend|void|release|status", args, map[string]func([]string) int{
		"configure": func(a []string) int {
			var goalID string
			var limitUnits optInt64
			return runSubRPC(cfg, "budget configure", "loopctl budget configure --goal <goal_id> --limit <units>", "budget.configure", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &limitUnits, "limit,limit-units")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID); err != nil {
						return nil, err
					}
					if goalID == "" || !limitUnits.set {
						return nil, &UsageError{Msg: "--goal and --limit are required"}
					}
					return map[string]any{"goal_id": goalID, "limit_units": limitUnits.val}, nil
				}, stdout, stderr)
		},
		"admit": func(a []string) int {
			var goalID, effectID, turnID string
			var units optInt64
			var reserve optBool
			return runSubRPC(cfg, "budget admit", "loopctl budget admit --goal <goal_id> --units <n> [--reserve --effect-id <id> [--turn-id <id>]]", "budget.admit", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &units, "units", &reserve, "reserve", &effectID, "effect-id", &turnID, "turn-id,turn")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID); err != nil {
						return nil, err
					}
					if goalID == "" || !units.set {
						return nil, &UsageError{Msg: "--goal and --units are required"}
					}
					if reserve.set && reserve.val && effectID == "" {
						return nil, &UsageError{Msg: "--effect-id is required when --reserve is set"}
					}
					p := map[string]any{"goal_id": goalID, "units": units.val}
					setOpts(p, "reserve", reserve, "effect_id", effectID, "turn_id", turnID)
					return p, nil
				}, stdout, stderr)
		},
		"spend": func(a []string) int {
			var goalID, effectID, turnID, todoID, replanID, kind, reservationEffectID string
			var units optInt64
			var allowOverrun optBool
			return runSubRPC(cfg, "budget spend", "loopctl budget spend --goal <goal_id> --effect-id <id> --units <n> [--turn <id>] [--todo <id>] [--replan <id>] [--kind <kind>] [--reservation-effect-id <id>] [--allow-overrun]", "budget.spend", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &effectID, "effect-id", &units, "units", &turnID, "turn,turn-id", &todoID, "todo,todo-id", &replanID, "replan,replan-id", &kind, "kind", &reservationEffectID, "reservation-effect-id", &allowOverrun, "allow-overrun")
				},
				func(pos []string) (map[string]any, error) {
					if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					if goalID == "" || effectID == "" || !units.set {
						return nil, &UsageError{Msg: "--goal, --effect-id, and --units are required"}
					}
					p := map[string]any{"goal_id": goalID, "effect_id": effectID, "units": units.val}
					setOpts(p, "turn_id", turnID, "todo_id", todoID, "replan_id", replanID, "kind", kind, "reservation_effect_id", reservationEffectID)
					if allowOverrun.set && allowOverrun.val {
						p["allow_overrun"] = true
					}
					return p, nil
				}, stdout, stderr)
		},
		"void": func(a []string) int {
			var effectID, goalID, reason string
			return runSubRPC(cfg, "budget void", "loopctl budget void <effect_id> [--reason <text>] [--goal <goal_id>]", "budget.void", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &effectID, "effect-id", &goalID, "goal,goal-id", &reason, "reason")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &effectID); err != nil {
						return nil, err
					}
					if effectID == "" {
						return nil, &UsageError{Msg: "effect id is required"}
					}
					p := map[string]any{"effect_id": effectID}
					setOpts(p, "goal_id", goalID, "reason", reason)
					return p, nil
				}, stdout, stderr)
		},
		"release": func(a []string) int {
			var effectID, turnID, reason string
			return runSubRPC(cfg, "budget release", "loopctl budget release [--effect-id <id>] [--turn-id <id>] [--reason <str>]", "budget.release", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &effectID, "effect-id", &turnID, "turn-id,turn", &reason, "reason")
				},
				func(pos []string) (map[string]any, error) {
					if turnID == "" {
						if err := fillPos(pos, &effectID); err != nil {
							return nil, err
						}
					} else if err := rejectExtraPos(pos); err != nil {
						return nil, err
					}
					if effectID == "" && turnID == "" {
						return nil, &UsageError{Msg: "--effect-id or --turn-id is required"}
					}
					p := map[string]any{}
					setOpts(p, "effect_id", effectID, "turn_id", turnID, "reason", reason)
					return p, nil
				}, stdout, stderr)
		},
		"status": func(a []string) int {
			var goalID string
			return runSubRPC(cfg, "budget status", "loopctl budget status <goal_id>", "budget.status", a,
				func(fs *flag.FlagSet) { bindFlags(fs, &goalID, "goal,goal-id") },
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID); err != nil {
						return nil, err
					}
					if goalID == "" {
						return nil, &UsageError{Msg: "goal id is required"}
					}
					return map[string]any{"goal_id": goalID}, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- verify gate|register|register-gate|record|record-result|decide|decide-human|list-results|eval ---

func runVerify(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	gateFn := func(a []string) int {
		var id, goalID, name, kind, taskID, specStr string
		var required, requireIndependentReviewer optBool
		var ifLedgerSeq optInt64
		return runSubRPC(cfg, "verify register", "loopctl verify register-gate --goal <goal_id> --name <name> [--kind automated|human] [--task-id <id>] [--required=true|false] [--require-independent-reviewer=true|false] [--id <id>] [--spec <json>] [--if-ledger-seq <n>]", "verify.register_gate", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &id, "id", &goalID, "goal,goal-id", &name, "name", &kind, "kind", &taskID, "task-id,task", &required, "required", &requireIndependentReviewer, "require-independent-reviewer", &specStr, "spec", &ifLedgerSeq, "if-ledger-seq")
			},
			func(pos []string) (map[string]any, error) {
				if err := fillPos(pos, &goalID, &name); err != nil {
					return nil, err
				}
				if goalID == "" || name == "" {
					return nil, &UsageError{Msg: "--goal and --name are required"}
				}
				if kind != "" {
					if err := validateEnum("kind", kind, "automated", "human"); err != nil {
						return nil, err
					}
				}
				if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
					return nil, err
				}
				reqVal := true
				if required.set {
					reqVal = required.val
				}
				p := map[string]any{"goal_id": goalID, "name": name, "required": reqVal}
				setOpts(p, "id", id, "kind", kind, "task_id", taskID, "require_independent_reviewer", requireIndependentReviewer)
				if err := setJSON(p, "spec", "spec", specStr); err != nil {
					return nil, err
				}
				setOpts(p, "if_ledger_seq", ifLedgerSeq)
				return p, nil
			}, stdout, stderr)
	}

	recordFn := func(a []string) int {
		var id, gateID, goalID, turnID, evidenceStr, subjectSHA, actor, candidateStr, effectID string
		var artifacts stringList
		var passed, allowSelfReview optBool
		var ifLedgerSeq optInt64
		return runSubRPC(cfg, "verify record", "loopctl verify record-result --gate <gate_id> --goal <goal_id> --passed=true|false [--turn <id>] [--subject-sha <sha>] [--actor <name>] [--artifacts <uri1,uri2>] [--candidate <json>] [--effect-id <id>] [--allow-self-review] [--evidence <json>] [--if-ledger-seq <n>]", "verify.record_result", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &id, "id", &gateID, "gate,gate-id", &goalID, "goal,goal-id", &turnID, "turn,turn-id", &passed, "passed", &subjectSHA, "subject-sha", &actor, "actor", &artifacts, "artifacts", &artifacts, "artifact-refs", &artifacts, "artifact", &candidateStr, "candidate", &effectID, "effect-id", &allowSelfReview, "allow-self-review", &evidenceStr, "evidence", &ifLedgerSeq, "if-ledger-seq")
			},
			func(pos []string) (map[string]any, error) {
				if err := rejectExtraPos(pos); err != nil {
					return nil, err
				}
				if gateID == "" || goalID == "" || !passed.set {
					return nil, &UsageError{Msg: "--gate, --goal, and --passed are required"}
				}
				if err := validateNonNegative("if-ledger-seq", ifLedgerSeq); err != nil {
					return nil, err
				}
				p := map[string]any{"gate_id": gateID, "goal_id": goalID, "passed": passed.val}
				setOpts(p, "id", id, "turn_id", turnID, "effect_id", effectID)
				setTrims(p, "subject_sha", subjectSHA, "actor", actor)
				setOpts(p, "artifact_refs", []string(artifacts))
				if err := setJSON(p, "candidate", "candidate", candidateStr); err != nil {
					return nil, err
				}
				setOpts(p, "allow_self_review", allowSelfReview)
				if err := setJSON(p, "evidence", "evidence", evidenceStr); err != nil {
					return nil, err
				}
				setOpts(p, "if_ledger_seq", ifLedgerSeq)
				return p, nil
			}, stdout, stderr)
	}

	decideFn := func(a []string) int {
		var gateID, decision, actor, effectID, note, taskID, redirectTitle, redirectID, subjectSHA string
		var allowSelfReview optBool
		var ifLedgerSeq optInt64
		return runSubRPC(cfg, "verify decide", "loopctl verify decide-human <gate-id> --decision approve|reject|redirect --actor <name> --effect-id <id> [--subject-sha <sha>] [--allow-self-review] [--note <str>] [--task-id <id>] [--redirect-title <str>] [--redirect-id <id>] [--if-ledger-seq <n>]", "verify.decide_human", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &gateID, "gate-id,gate", &decision, "decision", &actor, "actor", &effectID, "effect-id", &subjectSHA, "subject-sha", &allowSelfReview, "allow-self-review", &note, "note", &taskID, "task-id,task", &redirectTitle, "redirect-title", &redirectID, "redirect-id", &ifLedgerSeq, "if-ledger-seq")
			},
			func(pos []string) (map[string]any, error) {
				if err := fillPos(pos, &gateID); err != nil {
					return nil, err
				}
				if gateID == "" || decision == "" || actor == "" || effectID == "" {
					return nil, &UsageError{Msg: "gate id, --decision, --actor, and --effect-id are required"}
				}
				if err := cmp.Or(validateEnum("decision", decision, "approve", "reject", "redirect"), validateNonNegative("if-ledger-seq", ifLedgerSeq)); err != nil {
					return nil, err
				}
				p := map[string]any{
					"gate_id":   gateID,
					"decision":  decision,
					"actor":     actor,
					"effect_id": effectID,
				}
				setTrims(p, "subject_sha", subjectSHA)
				setOpts(p, "allow_self_review", allowSelfReview, "note", note, "task_id", taskID)
				if redirectTitle != "" || redirectID != "" {
					rt := map[string]any{}
					if redirectID != "" {
						rt["id"] = redirectID
					}
					if redirectTitle != "" {
						rt["title"] = redirectTitle
					}
					p["redirect_task"] = rt
				}
				setOpts(p, "if_ledger_seq", ifLedgerSeq)
				return p, nil
			}, stdout, stderr)
	}

	listResultsFn := func(a []string) int {
		var goalID, gateID, taskID string
		var limit optInt64
		return runSubRPC(cfg, "verify list-results", "loopctl verify list-results --goal <goal_id> [--gate <gate_id>] [--task <task_id>] [--limit <n>]", "verify.list_results", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &goalID, "goal,goal-id", &gateID, "gate,gate-id", &taskID, "task,task-id", &limit, "limit")
			},
			func(pos []string) (map[string]any, error) {
				if err := fillPos(pos, &goalID); err != nil {
					return nil, err
				}
				if goalID == "" {
					return nil, &UsageError{Msg: "--goal is required"}
				}
				if err := validatePositive("limit", limit); err != nil {
					return nil, err
				}
				p := map[string]any{"goal_id": goalID}
				setOpts(p, "gate_id", gateID, "task_id", taskID, "limit", limit)
				return p, nil
			}, stdout, stderr)
	}

	evalFn := func(a []string) int {
		var goalID, taskID, expectedBaseSHA, expectedSubjectSHA, candidateStr string
		var strict optBool
		return runSubRPC(cfg, "verify eval", "loopctl verify evaluate <goal_id> [--task-id <id>] [--expected-base-sha <sha>] [--expected-subject-sha <sha>] [--candidate <json>] [--strict]", "verify.evaluate", a,
			func(fs *flag.FlagSet) {
				bindFlags(fs, &goalID, "goal,goal-id", &taskID, "task-id,task", &expectedBaseSHA, "expected-base-sha", &expectedSubjectSHA, "expected-subject-sha", &candidateStr, "candidate", &strict, "strict")
			},
			func(pos []string) (map[string]any, error) {
				if err := fillPos(pos, &goalID); err != nil {
					return nil, err
				}
				if goalID == "" {
					return nil, &UsageError{Msg: "goal id is required"}
				}
				p := map[string]any{"goal_id": goalID}
				setOpts(p, "task_id", taskID)
				setTrims(p, "expected_base_sha", expectedBaseSHA, "expected_subject_sha", expectedSubjectSHA)
				if err := setJSON(p, "candidate", "candidate", candidateStr); err != nil {
					return nil, err
				}
				setOpts(p, "strict", strict)
				return p, nil
			}, stdout, stderr)
	}

	return dispatchSub("verify", "gate|register|register-gate|record|record-result|decide|decide-human|list-results|eval|evaluate", args, map[string]func([]string) int{
		"gate":          gateFn,
		"register":      gateFn,
		"register-gate": gateFn,
		"register_gate": gateFn,
		"record":        recordFn,
		"record-result": recordFn,
		"record_result": recordFn,
		"decide":        decideFn,
		"decide-human":  decideFn,
		"decide_human":  decideFn,
		"list-results":  listResultsFn,
		"list_results":  listResultsFn,
		"results":       listResultsFn,
		"eval":          evalFn,
		"evaluate":      evalFn,
	}, stdout, stderr)
}

// --- board register|post|read|wait|snapshot ---

func runBoard(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	waitFn := func(a []string) int {
		callCfg := *cfg
		var goalID, agentID, visibility string
		var channels stringList
		var afterSeq, timeoutMS, limit optInt64
		var mentionsOnly optBool

		fs := newSubFlagSet("loopctl board wait", &callCfg)
		bindFlags(fs, &goalID, "goal,goal-id", &agentID, "agent,agent-id", &channels, "channels", &channels, "channel", &afterSeq, "after-seq", &mentionsOnly, "mentions-only", &timeoutMS, "timeout-ms", &limit, "limit", &visibility, "visibility,visibility-filter")

		pos, err := parseFlexible(fs, a)
		if err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fmt.Fprintln(stdout, "Usage: loopctl board wait --goal <id> --agent <id> [--channels main,backend] [--after-seq N] [--mentions-only=true|false] [--timeout-ms N] [--limit N] [--visibility all|human|agent]")
				return ExitOK
			}
			fmt.Fprintf(stderr, "loopctl board wait: %v\n", err)
			return ExitUsageConn
		}
		if err := fillPos(pos, &goalID, &agentID); err != nil {
			fmt.Fprintf(stderr, "loopctl board wait: %v\n", err)
			return ExitUsageConn
		}
		if goalID == "" || agentID == "" {
			fmt.Fprintln(stderr, "loopctl board wait: --goal and --agent are required")
			return ExitUsageConn
		}
		if err := validateNonNegative("after-seq", afterSeq); err != nil {
			fmt.Fprintf(stderr, "loopctl board wait: %v\n", err)
			return ExitUsageConn
		}
		if err := validateNonNegative("timeout-ms", timeoutMS); err != nil {
			fmt.Fprintf(stderr, "loopctl board wait: %v\n", err)
			return ExitUsageConn
		}
		if err := validatePositive("limit", limit); err != nil {
			fmt.Fprintf(stderr, "loopctl board wait: %v\n", err)
			return ExitUsageConn
		}
		if visibility != "" {
			if err := validateEnum("visibility", visibility, "all", "human", "agent"); err != nil {
				fmt.Fprintf(stderr, "loopctl board wait: %v\n", err)
				return ExitUsageConn
			}
		}

		p := map[string]any{"goal_id": goalID, "agent_id": agentID}
		setOpts(p, "channels", []string(channels), "after_seq", afterSeq, "mentions_only", mentionsOnly, "timeout_ms", timeoutMS, "limit", limit, "visibility_filter", visibility)

		callCfg.timeout = resolveWatchClientTimeout(callCfg.timeout, timeoutMS)
		return executeRPC(&callCfg, "board.watch", p, stdout, stderr)
	}

	return dispatchSub("board", "register|post|read|wait|snapshot", args, map[string]func([]string) int{
		"register": func(a []string) int {
			var goalID, agentID, role, state string
			var channels stringList
			var mentionsOnly optBool
			return runSubRPC(cfg, "board register", "loopctl board register --goal <id> --agent <id> [--role worker|reviewer|coordinator] [--state working|waiting|stopped|killed] [--channels main,backend] [--mentions-only=true|false]", "board.register", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &agentID, "agent,agent-id", &role, "role", &state, "state", &channels, "channels", &channels, "channel", &mentionsOnly, "mentions-only")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID, &agentID); err != nil {
						return nil, err
					}
					if goalID == "" || agentID == "" {
						return nil, &UsageError{Msg: "--goal and --agent are required"}
					}
					if state != "" {
						if err := validateEnum("state", state, "working", "waiting", "stopped", "killed"); err != nil {
							return nil, err
						}
					}
					p := map[string]any{"goal_id": goalID, "agent_id": agentID}
					setOpts(p, "role", role, "state", state, "channels", []string(channels), "mentions_only", mentionsOnly)
					return p, nil
				}, stdout, stderr)
		},
		"post": func(a []string) int {
			var goalID, sender, channel, kind, visibility, effectID, body string
			var mentions stringList
			var refs int64List
			var artifacts repeatedString
			var ifChannelSeq optInt64
			var strictMentions optBool
			return runSubRPC(cfg, "board post", "loopctl board post --goal <id> --sender <id> [--channel main] [--mention a1,a2] [--kind brief|update|review|blocker|handoff|done|decision] [--refs 12,15] [--artifact path1] [--visibility public|agent_only|quiet_for_people] [--if-channel-seq N] [--effect-id id] [--strict-mentions=true|false] <body>", "board.post", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &sender, "sender,from", &channel, "channel,ch", &mentions, "mention", &mentions, "mentions", &kind, "kind", &refs, "refs", &refs, "ref", &artifacts, "artifact", &artifacts, "artifacts", &visibility, "visibility", &ifChannelSeq, "if-channel-seq", &effectID, "effect-id", &strictMentions, "strict-mentions", &body, "body")
				},
				func(pos []string) (map[string]any, error) {
					if body == "" {
						body = strings.Join(pos, " ")
					} else if len(pos) > 0 {
						return nil, &UsageError{Msg: "unexpected positional arguments when --body is set"}
					}
					if goalID == "" || sender == "" || strings.TrimSpace(body) == "" {
						return nil, &UsageError{Msg: "--goal, --sender, and non-empty body are required"}
					}
					if kind != "" {
						if err := validateEnum("kind", kind, "brief", "update", "review", "blocker", "handoff", "done", "decision"); err != nil {
							return nil, err
						}
					}
					if visibility != "" {
						if err := validateEnum("visibility", visibility, "public", "agent_only", "quiet_for_people"); err != nil {
							return nil, err
						}
					}
					if err := validateNonNegative("if-channel-seq", ifChannelSeq); err != nil {
						return nil, err
					}
					p := map[string]any{"goal_id": goalID, "sender": sender, "body": body}
					setOpts(p, "channel", channel, "mentions", []string(mentions), "kind", kind, "refs", []int64(refs), "artifacts", []string(artifacts), "visibility", visibility, "if_channel_seq", ifChannelSeq, "effect_id", effectID, "strict_mentions", strictMentions)
					return p, nil
				}, stdout, stderr)
		},
		"read": func(a []string) int {
			var goalID, agentID, channel, visibility string
			var afterSeq, limit, maxBytes optInt64
			var seqs int64List
			var kinds stringList
			var advanceCursor optBool
			return runSubRPC(cfg, "board read", "loopctl board read --goal <id> [--agent <id>] [--channel main] [--after-seq N] [--seqs 12,15] [--kinds k1,k2] [--limit N] [--max-bytes N] [--visibility all|human|agent] [--advance-cursor]", "board.read", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &agentID, "agent,agent-id", &channel, "channel,ch", &afterSeq, "after-seq", &seqs, "seqs", &kinds, "kinds", &limit, "limit", &maxBytes, "max-bytes", &visibility, "visibility,visibility-filter", &advanceCursor, "advance-cursor")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID); err != nil {
						return nil, err
					}
					if goalID == "" {
						return nil, &UsageError{Msg: "--goal is required"}
					}
					if advanceCursor.set && advanceCursor.val && agentID == "" {
						return nil, &UsageError{Msg: "--agent is required when --advance-cursor is set"}
					}
					if err := cmp.Or(validateNonNegative("after-seq", afterSeq), validatePositive("limit", limit), validatePositive("max-bytes", maxBytes)); err != nil {
						return nil, err
					}
					for _, k := range kinds {
						if err := validateEnum("kinds", k, "brief", "update", "review", "blocker", "handoff", "done", "decision"); err != nil {
							return nil, err
						}
					}
					if visibility != "" {
						if err := validateEnum("visibility", visibility, "all", "human", "agent"); err != nil {
							return nil, err
						}
					}
					p := map[string]any{"goal_id": goalID}
					setOpts(p, "agent_id", agentID, "channel", channel, "after_seq", afterSeq, "seqs", []int64(seqs), "kinds", []string(kinds), "limit", limit, "max_bytes", maxBytes, "visibility_filter", visibility, "advance_cursor", advanceCursor)
					return p, nil
				}, stdout, stderr)
		},
		"wait":  waitFn,
		"watch": waitFn,
		"snapshot": func(a []string) int {
			var goalID, agentID, channel, visibility string
			var sinceSeq, messageLimit, maxBytes optInt64
			var noMessages optBool
			return runSubRPC(cfg, "board snapshot", "loopctl board snapshot --goal <id> [--agent <id>] [--channel main] [--since-seq N] [--no-messages] [--message-limit N] [--max-bytes N] [--visibility all|human|agent]", "board.snapshot", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &goalID, "goal,goal-id", &agentID, "agent,agent-id", &channel, "channel,ch", &sinceSeq, "since-seq", &noMessages, "no-messages", &messageLimit, "message-limit,limit", &maxBytes, "max-bytes", &visibility, "visibility,visibility-filter")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &goalID); err != nil {
						return nil, err
					}
					if goalID == "" {
						return nil, &UsageError{Msg: "--goal is required"}
					}
					if err := cmp.Or(validateNonNegative("since-seq", sinceSeq), validatePositive("message-limit", messageLimit), validatePositive("max-bytes", maxBytes)); err != nil {
						return nil, err
					}
					if visibility != "" {
						if err := validateEnum("visibility", visibility, "all", "human", "agent"); err != nil {
							return nil, err
						}
					}
					p := map[string]any{"goal_id": goalID}
					setOpts(p, "agent_id", agentID, "channel", channel, "since_seq", sinceSeq)
					if noMessages.set {
						p["include_messages"] = !noMessages.val
					}
					setOpts(p, "message_limit", messageLimit, "max_bytes", maxBytes, "visibility_filter", visibility)
					return p, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- auth status|lease|revoke ---

func runAuth(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("auth", "status|lease|revoke", args, map[string]func([]string) int{
		"status": func(a []string) int {
			var principal string
			return runSubRPC(cfg, "auth status", "loopctl auth status --principal <principal>", "auth.status", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &principal, "principal")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &principal); err != nil {
						return nil, err
					}
					principal = strings.TrimSpace(principal)
					if principal == "" {
						return nil, &UsageError{Msg: "--principal is required"}
					}
					return map[string]any{"principal": principal}, nil
				}, stdout, stderr)
		},
		"lease": func(a []string) int {
			var principal string
			var scopes stringList
			var minValidityMS, ttlMS optInt64
			return runSubRPC(cfg, "auth lease", "loopctl auth lease --principal <principal> [--scopes <s1,s2>] [--min-validity-ms <ms>] [--ttl-ms <ms>]", "auth.lease", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &principal, "principal", &scopes, "scopes", &scopes, "scope", &minValidityMS, "min-validity-ms", &ttlMS, "ttl-ms")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &principal); err != nil {
						return nil, err
					}
					principal = strings.TrimSpace(principal)
					if principal == "" {
						return nil, &UsageError{Msg: "--principal is required"}
					}
					if err := cmp.Or(validateNonNegative("min-validity-ms", minValidityMS), validatePositive("ttl-ms", ttlMS)); err != nil {
						return nil, err
					}
					p := map[string]any{"principal": principal}
					setOpts(p, "scopes", []string(scopes), "min_validity_ms", minValidityMS, "ttl_ms", ttlMS)
					return p, nil
				}, stdout, stderr)
		},
		"revoke": func(a []string) int {
			var principal string
			var generation optInt64
			return runSubRPC(cfg, "auth revoke", "loopctl auth revoke --principal <principal> [--generation <n>]", "auth.revoke", a,
				func(fs *flag.FlagSet) {
					bindFlags(fs, &principal, "principal", &generation, "generation")
				},
				func(pos []string) (map[string]any, error) {
					if err := fillPos(pos, &principal); err != nil {
						return nil, err
					}
					principal = strings.TrimSpace(principal)
					if principal == "" {
						return nil, &UsageError{Msg: "--principal is required"}
					}
					if err := validatePositive("generation", generation); err != nil {
						return nil, err
					}
					p := map[string]any{"principal": principal}
					setOpts(p, "generation", generation)
					return p, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}
