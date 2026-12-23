// Package web holds the built UI. Run "npm run build" here before "go build" to include it.
package web

import "embed"

// Dist is the output of the build, or only .keep when the UI was not built.
//
//go:embed all:dist
var Dist embed.FS
