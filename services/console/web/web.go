// Package web embeds the console's static files.
package web

import "embed"

//go:embed static
var FS embed.FS
