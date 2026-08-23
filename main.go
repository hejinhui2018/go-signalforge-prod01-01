// Command signalforge is the entry point for the SignalForge maintenance
// dispatch system. It dispatches to the command package, which implements the
// `serve` and `smoke` subcommands.
package main

import (
	"context"
	"fmt"
	"os"

	"signalforge/command"
)

func main() {
	ctx := context.Background()
	os.Exit(command.Run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// guard keeps the compiler honest about unused fmt import in some builds.
var _ = fmt.Sprintf
