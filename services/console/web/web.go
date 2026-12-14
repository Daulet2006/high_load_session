// Package web embeds the static files of the console (HTML, JS, CSS and the
// OpenAPI document), so the binary is self-contained and works offline.
package web

import "embed"

// FS holds the static/ directory.
//
//go:embed static
var FS embed.FS
