package ea

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

func (e *EA) ensureIDs() error {
	// Load from disk if present
	path := e.opts.StatePath
	if path == "" {
		path = "./ea_state.json"
	}
	if b, err := os.ReadFile(path); err == nil {
		var s persisted
		if json.Unmarshal(b, &s) == nil && s.TradingAccID != "" {
			e.state = s
			return nil
		}
	}
	// Otherwise register app
	url := fmt.Sprintf("http://%s/apps/create/%s", e.opts.ServerName, e.opts.AppName)
	resp, err := e.cli.Post(url, "application/json", http.NoBody)
	if err != nil {
		return fmt.Errorf("apps/create: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("apps/create bad status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var s string
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return fmt.Errorf("apps/create decode: %w", err)
	}
	if s == "" {
		return fmt.Errorf("apps/create missing fields: %+v", s)
	}
	e.state = persisted{TradingAccID: s}
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	_ = os.WriteFile(path, mustJSON(s), 0o644)
	return nil
}
