package server

import "embed"

// uiFS holds the dashboard: plain HTML, CSS and JavaScript, no build step.
//
//go:embed ui
var uiFS embed.FS
