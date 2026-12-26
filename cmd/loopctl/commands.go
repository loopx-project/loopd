package main

import (
	"bytes"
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

const Version = "0.1.0"

const (
	ExitOK        = 0
	ExitRPCError  = 1
	ExitUsageConn = 2
)

type globalConfig struct {
	socket   string
	timeout  time.Duration
	pretty   bool
	envelope bool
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
	fs.Var(&durationFlag{target: &cfg.timeout}, "timeout", "Dial/read timeout duration")
	fs.Var(&durationFlag{target: &cfg.timeout}, "t", "Dial/read timeout duration")
	fs.BoolVar(&cfg.pretty, "pretty", cfg.pretty, "Pretty-print JSON output")
	fs.BoolVar(&cfg.envelope, "envelope", cfg.envelope, "Print full NDJSON response envelope")
	fs.BoolVar(&cfg.envelope, "raw", cfg.envelope, "Alias for --envelope")
}

func bindStr(fs *flag.FlagSet, p *string, usage string, names ...string) {
	for _, n := range names {
		fs.StringVar(p, n, "", usage)
	}
}

func bindInt(fs *flag.FlagSet, p *optInt64, usage string, names ...string) {
	for _, n := range names {
		fs.Var(p, n, usage)
	}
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
		printRootUsage(stdout)
		return ExitOK
	case "version":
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
  task                   Task DAG operations (add|get|list|claim|complete|fail|supersede)
  lease                  Fenced leases (acquire|renew|release|sweep)
  turn                   Turn & ledger (begin|event|settle|recover|ledger)
  budget                 Budget accounting (configure|admit|spend|void|status)
  verify                 Verifier gates (gate|record|eval)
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
	return NewClient(sock, cfg.timeout), nil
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

func fillPos(pos []string, targets ...*string) {
	idx := 0
	for _, t := range targets {
		if strings.TrimSpace(*t) == "" && idx < len(pos) {
			*t = pos[idx]
			idx++
		}
	}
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
	var dbFlag, scriptFlag, nodeFlag, logFlag string
	var flushMS, maxBatch optInt64
	fs.StringVar(&dbFlag, "db", "", "SQLite WAL database path")
	fs.StringVar(&scriptFlag, "daemon-script", "", "Path to compiled daemon.js")
	fs.StringVar(&nodeFlag, "node", "", "Node.js binary (default $LOOPD_NODE_BIN or node)")
	fs.StringVar(&logFlag, "log", "", "Log file for detached daemon output")
	fs.Var(&flushMS, "flush-ms", "Group commit flush delay in ms")
	fs.Var(&maxBatch, "max-batch", "Group commit max batch size")

	pos, err := parseFlexible(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(stdout, "Usage: loopctl daemon start [--socket <path>] [--db <path>] [--daemon-script <path>] [--node <bin>] [--flush-ms <n>] [--max-batch <n>] [--log <path>]")
			return ExitOK
		}
		fmt.Fprintf(stderr, "loopctl daemon start: %v\n", err)
		return ExitUsageConn
	}
	if len(pos) > 0 {
		fmt.Fprintf(stderr, "loopctl daemon start: unexpected arguments: %s\n", strings.Join(pos, " "))
		return ExitUsageConn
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
	if flushMS.set {
		daemonArgs = append(daemonArgs, "--flush-ms", strconv.FormatInt(flushMS.val, 10))
	}
	if maxBatch.set {
		daemonArgs = append(daemonArgs, "--max-batch", strconv.FormatInt(maxBatch.val, 10))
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

	sockPath, err := ResolveSocketPath(cfg.socket)
	if err != nil {
		return handleError(err, stderr)
	}
	resp, err := NewClient(sockPath, cfg.timeout).Call(context.Background(), "system.shutdown", nil)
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

	sockPath, err := ResolveSocketPath(cfg.socket)
	if err != nil {
		return handleError(err, stderr)
	}
	resp, err := NewClient(sockPath, cfg.timeout).Call(context.Background(), "system.health", nil)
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
			var id, title, specStr string
			return runSubRPC(cfg, "goal create", "loopctl goal create [--id <id>] --title <title> [--spec <json>]", "goal.create", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Goal ID", "id")
					bindStr(fs, &title, "Goal title", "title")
					bindStr(fs, &specStr, "Optional JSON spec", "spec")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &title)
					if strings.TrimSpace(title) == "" {
						return nil, &UsageError{Msg: "--title (or positional title) is required"}
					}
					p := map[string]any{"title": title}
					if id != "" {
						p["id"] = id
					}
					if specStr != "" {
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
				func(fs *flag.FlagSet) { bindStr(fs, &id, "Goal ID", "id") },
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id)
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
					bindStr(fs, &status, "Filter by status", "status")
					bindInt(fs, &limit, "Max goals", "limit")
					bindInt(fs, &offset, "Offset", "offset")
				},
				func([]string) (map[string]any, error) {
					p := map[string]any{}
					if status != "" {
						p["status"] = status
					}
					if limit.set {
						p["limit"] = limit.val
					}
					if offset.set {
						p["offset"] = offset.val
					}
					return p, nil
				}, stdout, stderr)
		},
		"transition": func(a []string) int {
			var id, toStatus, reason string
			var expectedVersion optInt64
			return runSubRPC(cfg, "goal transition", "loopctl goal transition <id> <status> [--expected-version <n>] [--reason <text>]", "goal.transition", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Goal ID", "id")
					bindStr(fs, &toStatus, "Target status", "to", "status")
					bindStr(fs, &reason, "Transition reason", "reason")
					bindInt(fs, &expectedVersion, "Expected CAS version", "expected-version")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id, &toStatus)
					if id == "" || toStatus == "" {
						return nil, &UsageError{Msg: "goal id and target status (--to/--status) are required"}
					}
					p := map[string]any{"id": id, "to_status": toStatus}
					if expectedVersion.set {
						p["expected_version"] = expectedVersion.val
					}
					if reason != "" {
						p["reason"] = reason
					}
					return p, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- task add|get|list|claim|complete|fail|supersede ---

func runTask(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("task", "add|get|list|claim|complete|fail|supersede", args, map[string]func([]string) int{
		"add": func(a []string) int {
			var id, goalID, title, payloadStr string
			var deps stringList
			return runSubRPC(cfg, "task add", "loopctl task add --goal <goal_id> --title <title> [--id <id>] [--depends-on <ids>] [--payload <json>]", "task.add", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Task ID", "id")
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &title, "Task title", "title")
					bindStr(fs, &payloadStr, "JSON payload", "payload")
					fs.Var(&deps, "depends-on", "Upstream task IDs")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &goalID, &title)
					if goalID == "" || title == "" {
						return nil, &UsageError{Msg: "--goal and --title are required"}
					}
					p := map[string]any{"goal_id": goalID, "title": title}
					if id != "" {
						p["id"] = id
					}
					if len(deps) > 0 {
						p["depends_on"] = []string(deps)
					}
					if payloadStr != "" {
						raw, err := parseJSONArg("payload", payloadStr)
						if err != nil {
							return nil, err
						}
						p["payload"] = raw
					}
					return p, nil
				}, stdout, stderr)
		},
		"get": func(a []string) int {
			var id string
			return runSubRPC(cfg, "task get", "loopctl task get <id>", "task.get", a,
				func(fs *flag.FlagSet) { bindStr(fs, &id, "Task ID", "id") },
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id)
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					return map[string]any{"id": id}, nil
				}, stdout, stderr)
		},
		"list": func(a []string) int {
			var goalID, status, owner string
			var limit optInt64
			return runSubRPC(cfg, "task list", "loopctl task list [--goal <goal_id>] [--status <status>] [--owner <owner>] [--limit <n>]", "task.list", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &status, "Task status", "status")
					bindStr(fs, &owner, "Owner ID", "owner")
					bindInt(fs, &limit, "Max tasks", "limit")
				},
				func([]string) (map[string]any, error) {
					p := map[string]any{}
					if goalID != "" {
						p["goal_id"] = goalID
					}
					if status != "" {
						p["status"] = status
					}
					if owner != "" {
						p["owner"] = owner
					}
					if limit.set {
						p["limit"] = limit.val
					}
					return p, nil
				}, stdout, stderr)
		},
		"claim": func(a []string) int {
			var id, owner string
			var fencingToken, expectedVersion optInt64
			return runSubRPC(cfg, "task claim", "loopctl task claim <id> --owner <owner> [--fencing-token <n>] [--expected-version <n>]", "task.claim", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Task ID", "id")
					bindStr(fs, &owner, "Owner ID", "owner")
					bindInt(fs, &fencingToken, "Lease fencing token", "fencing-token", "token")
					bindInt(fs, &expectedVersion, "Expected CAS version", "expected-version")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id, &owner)
					if id == "" || owner == "" {
						return nil, &UsageError{Msg: "task id and --owner are required"}
					}
					p := map[string]any{"id": id, "owner": owner}
					if fencingToken.set {
						p["fencing_token"] = fencingToken.val
					}
					if expectedVersion.set {
						p["expected_version"] = expectedVersion.val
					}
					return p, nil
				}, stdout, stderr)
		},
		"complete": func(a []string) int {
			var id, owner, resultStr string
			var fencingToken, expectedVersion optInt64
			return runSubRPC(cfg, "task complete", "loopctl task complete <id> [--owner <owner>] [--fencing-token <n>] [--expected-version <n>] [--result <json>]", "task.complete", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Task ID", "id")
					bindStr(fs, &owner, "Owner ID", "owner")
					bindStr(fs, &resultStr, "JSON result", "result")
					bindInt(fs, &fencingToken, "Lease fencing token", "fencing-token", "token")
					bindInt(fs, &expectedVersion, "Expected CAS version", "expected-version")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id)
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					p := map[string]any{"id": id}
					if owner != "" {
						p["owner"] = owner
					}
					if fencingToken.set {
						p["fencing_token"] = fencingToken.val
					}
					if expectedVersion.set {
						p["expected_version"] = expectedVersion.val
					}
					if resultStr != "" {
						raw, err := parseJSONArg("result", resultStr)
						if err != nil {
							return nil, err
						}
						p["result"] = raw
					}
					return p, nil
				}, stdout, stderr)
		},
		"fail": func(a []string) int {
			var id, owner, errVal string
			var fencingToken, expectedVersion optInt64
			return runSubRPC(cfg, "task fail", "loopctl task fail <id> [--owner <owner>] [--error <text|json>] [--fencing-token <n>] [--expected-version <n>]", "task.fail", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Task ID", "id")
					bindStr(fs, &owner, "Owner ID", "owner")
					bindStr(fs, &errVal, "Failure error or reason", "error", "reason")
					bindInt(fs, &fencingToken, "Lease fencing token", "fencing-token", "token")
					bindInt(fs, &expectedVersion, "Expected CAS version", "expected-version")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id)
					if id == "" {
						return nil, &UsageError{Msg: "task id is required"}
					}
					p := map[string]any{"id": id}
					if owner != "" {
						p["owner"] = owner
					}
					if errVal != "" {
						trimmed := strings.TrimSpace(errVal)
						if (strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[")) && json.Valid([]byte(trimmed)) {
							p["error"] = json.RawMessage(trimmed)
						} else {
							p["error"] = errVal
						}
					}
					if fencingToken.set {
						p["fencing_token"] = fencingToken.val
					}
					if expectedVersion.set {
						p["expected_version"] = expectedVersion.val
					}
					return p, nil
				}, stdout, stderr)
		},
		"supersede": func(a []string) int {
			var id, newTaskID, title, payloadStr string
			var deps stringList
			var fencingToken, expectedVersion optInt64
			return runSubRPC(cfg, "task supersede", "loopctl task supersede <id> [--new-task-id <id>] [--title <title>] [--depends-on <ids>] [--payload <json>] [--fencing-token <n>] [--expected-version <n>]", "task.supersede", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Task ID", "id")
					bindStr(fs, &newTaskID, "Replacement task ID", "new-task-id", "by", "superseded-by")
					bindStr(fs, &title, "Replacement task title", "title")
					bindStr(fs, &payloadStr, "Replacement JSON payload", "payload")
					fs.Var(&deps, "depends-on", "Replacement task dependencies")
					bindInt(fs, &fencingToken, "Lease fencing token", "fencing-token", "token")
					bindInt(fs, &expectedVersion, "Expected CAS version", "expected-version")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &id, &newTaskID)
					if id == "" || (newTaskID == "" && title == "") {
						return nil, &UsageError{Msg: "task id and --new-task-id/--by (or --title) are required"}
					}
					p := map[string]any{"id": id}
					if newTaskID != "" {
						p["new_task_id"] = newTaskID
					}
					if title != "" {
						p["title"] = title
					}
					if len(deps) > 0 {
						p["depends_on"] = []string(deps)
					}
					if payloadStr != "" {
						raw, err := parseJSONArg("payload", payloadStr)
						if err != nil {
							return nil, err
						}
						p["payload"] = raw
					}
					if fencingToken.set {
						p["fencing_token"] = fencingToken.val
					}
					if expectedVersion.set {
						p["expected_version"] = expectedVersion.val
					}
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
		var nowMS, limit optInt64
		return runSubRPC(cfg, "lease sweep", "loopctl lease sweep [--now-ms <ms>] [--limit <n>]", "lease.sweep_expired", a,
			func(fs *flag.FlagSet) {
				bindInt(fs, &nowMS, "Override cutoff epoch ms", "now-ms")
				bindInt(fs, &limit, "Max leases to sweep", "limit")
			},
			func([]string) (map[string]any, error) {
				p := map[string]any{}
				if nowMS.set {
					p["now_ms"] = nowMS.val
				}
				if limit.set {
					p["limit"] = limit.val
				}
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
					bindStr(fs, &resourceKey, "Resource key", "resource", "key", "resource-key")
					bindStr(fs, &owner, "Lease owner", "owner")
					bindInt(fs, &ttlMS, "TTL in ms", "ttl-ms")
					fs.DurationVar(&ttlDur, "ttl", 0, "TTL duration")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &resourceKey, &owner)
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
					bindStr(fs, &resourceKey, "Resource key", "resource", "key", "resource-key")
					bindStr(fs, &owner, "Lease owner", "owner")
					bindInt(fs, &fencingToken, "Fencing token", "fencing-token", "token")
					bindInt(fs, &ttlMS, "TTL in ms", "ttl-ms")
					fs.DurationVar(&ttlDur, "ttl", 0, "TTL duration")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &resourceKey)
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
					bindStr(fs, &resourceKey, "Resource key", "resource", "key", "resource-key")
					bindStr(fs, &owner, "Lease owner", "owner")
					bindInt(fs, &fencingToken, "Fencing token", "fencing-token", "token")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &resourceKey)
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

// --- turn begin|event|settle|recover|ledger ---

func runTurn(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	eventFn := func(a []string) int {
		var goalID, turnID, kind, payloadStr string
		return runSubRPC(cfg, "turn event", "loopctl turn event --goal <goal_id> [--turn <turn_id>] --kind <kind> [--payload <json>]", "turn.record_event", a,
			func(fs *flag.FlagSet) {
				bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
				bindStr(fs, &turnID, "Turn ID", "turn", "turn-id")
				bindStr(fs, &kind, "Event kind", "kind")
				bindStr(fs, &payloadStr, "JSON payload", "payload")
			},
			func(pos []string) (map[string]any, error) {
				posIdx := 0
				if turnID == "" && goalID == "" && posIdx < len(pos) {
					turnID = pos[posIdx]
					posIdx++
				}
				if kind == "" && posIdx < len(pos) {
					kind = pos[posIdx]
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
				if goalID != "" {
					p["goal_id"] = goalID
				}
				if turnID != "" {
					p["turn_id"] = turnID
				}
				return p, nil
			}, stdout, stderr)
	}

	return dispatchSub("turn", "begin|event|settle|recover|ledger", args, map[string]func([]string) int{
		"begin": func(a []string) int {
			var id, goalID, taskID, agentID, effectID string
			return runSubRPC(cfg, "turn begin", "loopctl turn begin --goal <goal_id> --agent <agent_id> [--task <task_id>] [--id <id>] [--effect-id <id>]", "turn.begin", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &id, "Turn ID", "id")
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &taskID, "Task ID", "task", "task-id")
					bindStr(fs, &agentID, "Agent ID", "agent", "agent-id")
					bindStr(fs, &effectID, "Effect ID", "effect-id")
				},
				func([]string) (map[string]any, error) {
					if goalID == "" || agentID == "" {
						return nil, &UsageError{Msg: "--goal and --agent are required"}
					}
					p := map[string]any{"goal_id": goalID, "agent_id": agentID}
					if id != "" {
						p["id"] = id
					}
					if taskID != "" {
						p["task_id"] = taskID
					}
					if effectID != "" {
						p["effect_id"] = effectID
					}
					return p, nil
				}, stdout, stderr)
		},
		"event":        eventFn,
		"record_event": eventFn,
		"settle": func(a []string) int {
			var turnID, effectID, status, resultStr string
			return runSubRPC(cfg, "turn settle", "loopctl turn settle --turn <turn_id> --effect-id <id> [--status completed|failed|canceled] [--result <json>]", "turn.settle", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &turnID, "Turn ID", "turn", "turn-id", "id")
					bindStr(fs, &effectID, "Idempotency effect ID", "effect-id")
					fs.StringVar(&status, "status", "completed", "Settlement status")
					bindStr(fs, &resultStr, "JSON result", "result")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &turnID)
					if turnID == "" || effectID == "" {
						return nil, &UsageError{Msg: "--turn and --effect-id are required"}
					}
					p := map[string]any{"turn_id": turnID, "effect_id": effectID, "status": status}
					if resultStr != "" {
						raw, err := parseJSONArg("result", resultStr)
						if err != nil {
							return nil, err
						}
						p["result"] = raw
					}
					return p, nil
				}, stdout, stderr)
		},
		"recover": func(a []string) int {
			var goalID, agentID string
			var staleBeforeMS optInt64
			return runSubRPC(cfg, "turn recover", "loopctl turn recover [--goal <goal_id>] [--agent <agent_id>] [--stale-before-ms <ms>]", "turn.recover", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &agentID, "Agent ID", "agent", "agent-id")
					bindInt(fs, &staleBeforeMS, "Stale cutoff epoch ms", "stale-before-ms")
				},
				func([]string) (map[string]any, error) {
					p := map[string]any{}
					if goalID != "" {
						p["goal_id"] = goalID
					}
					if agentID != "" {
						p["agent_id"] = agentID
					}
					if staleBeforeMS.set {
						p["stale_before_ms"] = staleBeforeMS.val
					}
					return p, nil
				}, stdout, stderr)
		},
		"ledger": func(a []string) int {
			var goalID, turnID string
			var afterSeq, limit optInt64
			return runSubRPC(cfg, "turn ledger", "loopctl turn ledger [--goal <goal_id>] [--turn <turn_id>] [--after-seq <n>] [--limit <n>]", "turn.ledger", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &turnID, "Turn ID", "turn", "turn-id")
					bindInt(fs, &afterSeq, "After sequence number", "after-seq")
					bindInt(fs, &limit, "Max events", "limit")
				},
				func([]string) (map[string]any, error) {
					p := map[string]any{}
					if goalID != "" {
						p["goal_id"] = goalID
					}
					if turnID != "" {
						p["turn_id"] = turnID
					}
					if afterSeq.set {
						p["after_seq"] = afterSeq.val
					}
					if limit.set {
						p["limit"] = limit.val
					}
					return p, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- budget configure|admit|spend|void|status ---

func runBudget(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	return dispatchSub("budget", "configure|admit|spend|void|status", args, map[string]func([]string) int{
		"configure": func(a []string) int {
			var goalID string
			var limitUnits optInt64
			return runSubRPC(cfg, "budget configure", "loopctl budget configure --goal <goal_id> --limit <units>", "budget.configure", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindInt(fs, &limitUnits, "Limit units", "limit", "limit-units")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &goalID)
					if goalID == "" || !limitUnits.set {
						return nil, &UsageError{Msg: "--goal and --limit are required"}
					}
					return map[string]any{"goal_id": goalID, "limit_units": limitUnits.val}, nil
				}, stdout, stderr)
		},
		"admit": func(a []string) int {
			var goalID string
			var units optInt64
			return runSubRPC(cfg, "budget admit", "loopctl budget admit --goal <goal_id> --units <n>", "budget.admit", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindInt(fs, &units, "Units to admit", "units")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &goalID)
					if goalID == "" || !units.set {
						return nil, &UsageError{Msg: "--goal and --units are required"}
					}
					return map[string]any{"goal_id": goalID, "units": units.val}, nil
				}, stdout, stderr)
		},
		"spend": func(a []string) int {
			var goalID, effectID, turnID, todoID, replanID, kind string
			var units optInt64
			return runSubRPC(cfg, "budget spend", "loopctl budget spend --goal <goal_id> --effect-id <id> --units <n> [--turn <id>] [--todo <id>] [--replan <id>] [--kind <kind>]", "budget.spend", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &effectID, "Idempotency effect ID", "effect-id")
					bindInt(fs, &units, "Units to spend", "units")
					bindStr(fs, &turnID, "Turn ID", "turn", "turn-id")
					bindStr(fs, &todoID, "Todo ID", "todo", "todo-id")
					bindStr(fs, &replanID, "Replan ID", "replan", "replan-id")
					bindStr(fs, &kind, "Spend kind", "kind")
				},
				func([]string) (map[string]any, error) {
					if goalID == "" || effectID == "" || !units.set {
						return nil, &UsageError{Msg: "--goal, --effect-id, and --units are required"}
					}
					p := map[string]any{"goal_id": goalID, "effect_id": effectID, "units": units.val}
					if turnID != "" {
						p["turn_id"] = turnID
					}
					if todoID != "" {
						p["todo_id"] = todoID
					}
					if replanID != "" {
						p["replan_id"] = replanID
					}
					if kind != "" {
						p["kind"] = kind
					}
					return p, nil
				}, stdout, stderr)
		},
		"void": func(a []string) int {
			var effectID, goalID, reason string
			return runSubRPC(cfg, "budget void", "loopctl budget void <effect_id> [--reason <text>] [--goal <goal_id>]", "budget.void", a,
				func(fs *flag.FlagSet) {
					bindStr(fs, &effectID, "Effect ID", "effect-id")
					bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
					bindStr(fs, &reason, "Void reason", "reason")
				},
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &effectID)
					if effectID == "" {
						return nil, &UsageError{Msg: "effect id is required"}
					}
					p := map[string]any{"effect_id": effectID}
					if goalID != "" {
						p["goal_id"] = goalID
					}
					if reason != "" {
						p["reason"] = reason
					}
					return p, nil
				}, stdout, stderr)
		},
		"status": func(a []string) int {
			var goalID string
			return runSubRPC(cfg, "budget status", "loopctl budget status <goal_id>", "budget.status", a,
				func(fs *flag.FlagSet) { bindStr(fs, &goalID, "Goal ID", "goal", "goal-id") },
				func(pos []string) (map[string]any, error) {
					fillPos(pos, &goalID)
					if goalID == "" {
						return nil, &UsageError{Msg: "goal id is required"}
					}
					return map[string]any{"goal_id": goalID}, nil
				}, stdout, stderr)
		},
	}, stdout, stderr)
}

// --- verify gate|record|eval ---

func runVerify(cfg *globalConfig, args []string, stdout, stderr io.Writer) int {
	gateFn := func(a []string) int {
		var id, goalID, name, specStr string
		var required optBool
		return runSubRPC(cfg, "verify gate", "loopctl verify gate --goal <goal_id> --name <name> [--required=true|false] [--id <id>] [--spec <json>]", "verify.register_gate", a,
			func(fs *flag.FlagSet) {
				bindStr(fs, &id, "Gate ID", "id")
				bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
				bindStr(fs, &name, "Gate name", "name")
				fs.Var(&required, "required", "Whether gate is required (default true)")
				bindStr(fs, &specStr, "JSON gate spec", "spec")
			},
			func(pos []string) (map[string]any, error) {
				fillPos(pos, &goalID, &name)
				if goalID == "" || name == "" {
					return nil, &UsageError{Msg: "--goal and --name are required"}
				}
				reqVal := true
				if required.set {
					reqVal = required.val
				}
				p := map[string]any{"goal_id": goalID, "name": name, "required": reqVal}
				if id != "" {
					p["id"] = id
				}
				if specStr != "" {
					raw, err := parseJSONArg("spec", specStr)
					if err != nil {
						return nil, err
					}
					p["spec"] = raw
				}
				return p, nil
			}, stdout, stderr)
	}

	recordFn := func(a []string) int {
		var id, gateID, goalID, turnID, evidenceStr string
		var passed optBool
		return runSubRPC(cfg, "verify record", "loopctl verify record --gate <gate_id> --goal <goal_id> --passed=true|false [--turn <id>] [--evidence <json>]", "verify.record_result", a,
			func(fs *flag.FlagSet) {
				bindStr(fs, &id, "Result ID", "id")
				bindStr(fs, &gateID, "Gate ID", "gate", "gate-id")
				bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
				bindStr(fs, &turnID, "Turn ID", "turn", "turn-id")
				fs.Var(&passed, "passed", "Whether verification passed")
				bindStr(fs, &evidenceStr, "JSON evidence", "evidence")
			},
			func([]string) (map[string]any, error) {
				if gateID == "" || goalID == "" || !passed.set {
					return nil, &UsageError{Msg: "--gate, --goal, and --passed are required"}
				}
				p := map[string]any{"gate_id": gateID, "goal_id": goalID, "passed": passed.val}
				if id != "" {
					p["id"] = id
				}
				if turnID != "" {
					p["turn_id"] = turnID
				}
				if evidenceStr != "" {
					raw, err := parseJSONArg("evidence", evidenceStr)
					if err != nil {
						return nil, err
					}
					p["evidence"] = raw
				}
				return p, nil
			}, stdout, stderr)
	}

	evalFn := func(a []string) int {
		var goalID string
		var strict optBool
		return runSubRPC(cfg, "verify eval", "loopctl verify eval <goal_id> [--strict]", "verify.evaluate", a,
			func(fs *flag.FlagSet) {
				bindStr(fs, &goalID, "Goal ID", "goal", "goal-id")
				fs.Var(&strict, "strict", "Fail with GATE_FAILED when required gates fail")
			},
			func(pos []string) (map[string]any, error) {
				fillPos(pos, &goalID)
				if goalID == "" {
					return nil, &UsageError{Msg: "goal id is required"}
				}
				p := map[string]any{"goal_id": goalID}
				if strict.set {
					p["strict"] = strict.val
				}
				return p, nil
			}, stdout, stderr)
	}

	return dispatchSub("verify", "gate|record|eval", args, map[string]func([]string) int{
		"gate":          gateFn,
		"register_gate": gateFn,
		"record":        recordFn,
		"record_result": recordFn,
		"eval":          evalFn,
		"evaluate":      evalFn,
	}, stdout, stderr)
}
