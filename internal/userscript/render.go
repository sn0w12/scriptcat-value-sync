package userscript

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"text/template"
)

const Version = "1.0.0"

//go:embed engine.js
var engineTemplateSource string

var engineTemplate = template.Must(template.New("engine").Parse(engineTemplateSource))

type templateData struct {
	Version              string
	Group                string
	GroupJSON            string
	StorageName          string
	StorageNameJSON      string
	DefaultServerJSON    string
	DownloadURL          string
	ConnectHost          string
	PollIntervalMS       int
	LocalWatchIntervalMS int
}

func Render(group, storageName, baseURL string, pollIntervalMS, localWatchIntervalMS int) (string, error) {
	groupJSON, err := json.Marshal(group)
	if err != nil {
		return "", err
	}
	storageJSON, err := json.Marshal(storageName)
	if err != nil {
		return "", err
	}
	serverJSON, err := json.Marshal(baseURL)
	if err != nil {
		return "", err
	}
	connectHost := ""
	if parsed, err := url.Parse(baseURL); err == nil {
		connectHost = parsed.Hostname()
	}
	data := templateData{
		Version:              Version,
		Group:                group,
		GroupJSON:            string(groupJSON),
		StorageName:          storageName,
		StorageNameJSON:      string(storageJSON),
		DefaultServerJSON:    string(serverJSON),
		DownloadURL:          strings.TrimRight(baseURL, "/") + "/g/" + url.PathEscape(group) + "/sync.user.js",
		ConnectHost:          connectHost,
		PollIntervalMS:       pollIntervalMS,
		LocalWatchIntervalMS: localWatchIntervalMS,
	}
	var out strings.Builder
	if err := engineTemplate.Execute(&out, data); err != nil {
		return "", fmt.Errorf("render userscript: %w", err)
	}
	return out.String(), nil
}
