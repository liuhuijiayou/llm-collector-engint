package web

import "embed"

// DistFiles contains the Vite production bundle built by Docker.
//
//go:embed all:dist
var DistFiles embed.FS
