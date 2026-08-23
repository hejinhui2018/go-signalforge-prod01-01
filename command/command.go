// Package command implements the SignalForge CLI. It is a small Cobra-free
// subcommand router with two commands:
//
//	signalforge smoke   [--db PATH]   run the end-to-end lifecycle + recovery smoke
//	signalforge serve   [--addr ADDR] [--db PATH]  start the HTTP server
//
// The smoke command is the repeatable verification entry point: it exercises
// the full domain lifecycle, drains notifications, and proves recovery, all
// without external services.
package command

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"signalforge/app"
	"signalforge/domain"
	"signalforge/httpserver"
	"signalforge/workflow"
)

// Run is the CLI entry point. args are the program arguments excluding the
// program name. out and errOut are where reports are written.
func Run(ctx context.Context, args []string, out, errOut io.Writer) int {
	if len(args) == 0 {
		printUsage(errOut)
		return 2
	}
	switch args[0] {
	case "smoke":
		return runSmoke(ctx, args[1:], out, errOut)
	case "serve":
		return runServe(ctx, args[1:], out, errOut)
	case "-h", "--help", "help":
		printUsage(out)
		return 0
	default:
		fmt.Fprintf(errOut, "unknown command %q\n", args[0])
		printUsage(errOut)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "signalforge: maintenance dispatch coordinator")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "usage: signalforge <command> [flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "commands:")
	fmt.Fprintln(w, "  smoke   run the end-to-end lifecycle + recovery smoke test")
	fmt.Fprintln(w, "  serve   start the HTTP server")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "flags:")
	fmt.Fprintln(w, "  -db PATH    SQLite database path (default ':memory:')")
	fmt.Fprintln(w, "  -addr ADDR  HTTP listen address (default '127.0.0.1:8080')")
}

func runSmoke(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := flag.NewFlagSet("smoke", flag.ContinueOnError)
	fs.SetOutput(errOut)
	dbPath := fs.String("db", ":memory:", "SQLite database path (':memory:' for ephemeral)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	log := app.NewLogger(func(line string) { fmt.Fprintln(out, line) })
	cfg := app.DefaultConfig(*dbPath)
	cfg.DispatcherInterval = 0 // smoke drains explicitly
	rt, err := app.New(ctx, cfg, domain.NewMonotonicID(time.Now().UTC()), domain.SystemClock{}, log, nil)
	if err != nil {
		fmt.Fprintf(errOut, "smoke: init: %v\n", err)
		return 1
	}
	defer rt.Close()

	// Initial recovery: empty store.
	snap, err := rt.Recover(ctx)
	if err != nil {
		fmt.Fprintf(errOut, "smoke: initial recovery: %v\n", err)
		return 1
	}
	fmt.Fprintf(out, "smoke: initial recovery: orders=%d events=%d pending=%d\n",
		snap.OrderCount, snap.EventCount, snap.PendingNotifications)

	res, err := app.Smoke(ctx, rt)
	if err != nil {
		fmt.Fprintf(errOut, "smoke: FAILED: %v\n", err)
	}
	printSmokeResult(out, res)
	if err != nil || !res.Ok {
		return 1
	}

	// Second recovery proves persistence: reopen the store and re-run recovery.
	if *dbPath != ":memory:" {
		fmt.Fprintln(out, "smoke: reopening store to verify persistence...")
		// Close current runtime, reopen same path, recover.
		if err := rt.Close(); err != nil {
			fmt.Fprintf(errOut, "smoke: close for reopen: %v\n", err)
			return 1
		}
		rt2, err := app.New(ctx, cfg, domain.NewMonotonicID(time.Now().UTC()), domain.SystemClock{}, log, nil)
		if err != nil {
			fmt.Fprintf(errOut, "smoke: reopen: %v\n", err)
			return 1
		}
		defer rt2.Close()
		snap2, err := rt2.Recover(ctx)
		if err != nil {
			fmt.Fprintf(errOut, "smoke: reopen recovery: %v\n", err)
			return 1
		}
		fmt.Fprintf(out, "smoke: post-restart recovery: orders=%d events=%d pending=%d\n",
			snap2.OrderCount, snap2.EventCount, snap2.PendingNotifications)
		if snap2.OrderCount != 1 || snap2.EventCount != res.EventsAppended {
			fmt.Fprintf(errOut, "smoke: persistence check FAILED\n")
			return 1
		}
	}
	fmt.Fprintln(out, "smoke: OK")
	return 0
}

func printSmokeResult(w io.Writer, res app.SmokeResult) {
	fmt.Fprintf(w, "smoke: order=%s status=%s events=%d notifs_delivered=%d recovered_orders=%d recovered_events=%d duration=%s\n",
		res.OrderID, res.FinalStatus, res.EventsAppended, res.NotifsDelivered, res.RecoveredOrders, res.RecoveredEvents, res.Duration)
	for _, s := range res.Steps {
		fmt.Fprintf(w, "smoke:   step: %s\n", s)
	}
}

func runServe(ctx context.Context, args []string, out, errOut io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(errOut)
	addr := fs.String("addr", "127.0.0.1:8080", "HTTP listen address")
	dbPath := fs.String("db", "signalforge.db", "SQLite database path")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	log := app.NewLogger(func(line string) { fmt.Fprintln(out, line) })
	cfg := app.DefaultConfig(*dbPath)
	rt, err := app.New(ctx, cfg, domain.NewMonotonicID(time.Now().UTC()), domain.SystemClock{}, log, nil)
	if err != nil {
		fmt.Fprintf(errOut, "serve: init: %v\n", err)
		return 1
	}
	defer rt.Close()

	snap, err := rt.Recover(ctx)
	if err != nil {
		fmt.Fprintf(errOut, "serve: recovery: %v\n", err)
		return 1
	}
	log.Info("recovery complete", workflow.F("orders", snap.OrderCount), workflow.F("events", snap.EventCount), workflow.F("pending", snap.PendingNotifications))

	srv := httpserver.New(rt.Service, rt.Dispatcher, rt.Store, httpserver.Config{Addr: *addr})

	// Background dispatcher loop.
	dispatchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_ = rt.Dispatcher.DispatchLoop(dispatchCtx, cfg.DispatcherInterval)
	}()

	// Graceful shutdown on SIGINT/SIGTERM.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	select {
	case <-sig:
		log.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil {
			fmt.Fprintf(errOut, "serve: %v\n", err)
			return 1
		}
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		fmt.Fprintf(errOut, "serve: shutdown: %v\n", err)
		return 1
	}
	return 0
}
