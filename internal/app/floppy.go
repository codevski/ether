package app

import (
	"context"
	"strings"

	"github.com/braedonsaunders/ether/internal/floppy"
)

// floppyEnabled reports whether the owner has switched Floppy on and given
// it a server address.
func (a *App) floppyEnabled() bool {
	c := a.cfg.Get().Floppy
	return c.Enabled && strings.TrimSpace(c.BaseURL) != ""
}

// floppyService builds the delivery service for the configured Floppy
// server. Each viewer supplies their own API token in the console.
func (a *App) floppyService() floppy.Service {
	return floppy.Service{
		Client: floppy.Client{BaseURL: a.cfg.Get().Floppy.BaseURL},
		Tokens: floppy.TokenStore{DB: a.db, Sealer: a.cfg},
	}
}

// isViewer reports whether id names a current viewer.
func (a *App) isViewer(ctx context.Context, id int64) bool {
	users, err := a.users.Users(ctx)
	if err != nil {
		return false
	}
	for _, u := range users {
		if u.ID == id {
			return true
		}
	}
	return false
}
