// Command typhon is the Typhon CLI: it compiles, runs and reports load and
// journey tests, and runs the controller, worker and helper roles of a
// distributed run. The commands live in internal/cli.
package main

import (
	"os"

	"github.com/dipjyotimetia/typhon/internal/cli"
)

func main() {
	os.Exit(cli.Execute(os.Args[1:]))
}
