// Command workflow-plugin-data-engineering is a workflow engine external plugin
// providing CDC, lakehouse, time-series, graph, data quality, and multi-tenancy
// capabilities. It runs as a subprocess communicating with the host workflow
// engine via the go-plugin gRPC protocol.
package main

import (
	"github.com/GoCodeAlone/workflow-plugin-data-engineering/internal"
	sdk "github.com/GoCodeAlone/workflow/plugin/external/sdk"
)

// Version is stamped at release time via goreleaser ldflags (-X main.Version=<tag>).
var Version = "0.0.0"

func main() {
	sdk.Serve(internal.NewDataEngineeringPlugin(Version), sdk.WithBuildVersion(sdk.ResolveBuildVersion(Version)))
}
