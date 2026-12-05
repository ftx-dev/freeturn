package uri

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

const scheme = "freeturn://"

// schemeMulti - та же ссылка с несколькими ссылками на звонки (разных сервисов).
const schemeMulti = "freeturnx://"

const currentVersion = 1

// Config представляет параметры подключения из share-ссылки freeturn://.
type Config struct {
	Version        int
	Provider       string
	Peer           string
	Transport      string
	Mode           string
	Bond           bool
	ObfProfile     string
	ObfKey         string
	ObfTimingMs    int
	N              int
	StreamsPerCred int
	ClientID       string
	Listen         string
	DNSMode        string
	DNSServers     string
	KCP            *KCP
	Comment        string
	VKLink         string
	// VKLinks - все ссылки на звонки (freeturnx://); VKLink - первая из них.
	VKLinks []string
	WGConf  string
}

// wire - JSON-схема freeturn:// ссылок.
type wire struct {
	V              int      `json:"v"`
	Provider       string   `json:"provider"`
	Peer           string   `json:"peer"`
	Transport      string   `json:"transport,omitempty"`
	Mode           string   `json:"mode,omitempty"`
	Bond           bool     `json:"bond,omitempty"`
	Obf            string   `json:"obf,omitempty"`
	Key            string   `json:"key,omitempty"`
	TimingMs       int      `json:"timing,omitempty"`
	N              int      `json:"n,omitempty"`
	StreamsPerCred int      `json:"spc,omitempty"`
	ClientID       string   `json:"cid,omitempty"`
	Listen         string   `json:"listen,omitempty"`
	DNSMode        string   `json:"dns,omitempty"`
	DNSServers     string   `json:"dnss,omitempty"`
	KCP            *KCP     `json:"kcp,omitempty"`
	Name           string   `json:"name,omitempty"`
	VK             string   `json:"vk,omitempty"`
	WGConf         string   `json:"wg,omitempty"`
	Links          []string `json:"links,omitempty"`
}

// Parse разбирает строку freeturn://<base64url(json)>.
func Parse(s string) (*Config, error) {
	var payload string
	switch {
	case strings.HasPrefix(s, schemeMulti):
		payload = strings.TrimPrefix(s, schemeMulti)
	case strings.HasPrefix(s, scheme):
		payload = strings.TrimPrefix(s, scheme)
	default:
		return nil, errors.New("invalid scheme, expected freeturn:// or freeturnx://")
	}
	if payload == "" {
		return nil, errors.New("empty payload")
	}

	raw, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return nil, errors.New("invalid base64 payload")
	}

	var w wire
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, errors.New("invalid json payload")
	}
	if w.V != currentVersion {
		return nil, errors.New("unsupported link version")
	}
	if w.Provider == "" {
		return nil, errors.New("missing provider")
	}
	if w.Peer == "" {
		return nil, errors.New("missing peer")
	}

	return &Config{
		Version:        w.V,
		Provider:       w.Provider,
		Peer:           w.Peer,
		Transport:      w.Transport,
		Mode:           w.Mode,
		Bond:           w.Bond,
		ObfProfile:     w.Obf,
		ObfKey:         w.Key,
		ObfTimingMs:    w.TimingMs,
		N:              w.N,
		StreamsPerCred: w.StreamsPerCred,
		ClientID:       w.ClientID,
		Listen:         w.Listen,
		DNSMode:        w.DNSMode,
		DNSServers:     w.DNSServers,
		KCP:            w.KCP,
		Comment:        w.Name,
		VKLink:         firstNonEmpty(w.VK, w.Links),
		VKLinks:        w.Links,
		WGConf:         w.WGConf,
	}, nil
}

// String кодирует Config в freeturn://<base64url(json)>.
func (c *Config) String() string {
	w := wire{
		V:              currentVersion,
		Provider:       c.Provider,
		Peer:           c.Peer,
		Transport:      c.Transport,
		Mode:           c.Mode,
		Bond:           c.Bond,
		N:              c.N,
		StreamsPerCred: c.StreamsPerCred,
		ClientID:       c.ClientID,
		Listen:         c.Listen,
		DNSMode:        c.DNSMode,
		DNSServers:     c.DNSServers,
		KCP:            c.KCP,
		Name:           c.Comment,
		VK:             firstNonEmpty(c.VKLink, c.VKLinks),
		WGConf:         c.WGConf,
	}
	prefix := scheme
	if len(c.VKLinks) > 1 {
		w.Links, prefix = c.VKLinks, schemeMulti
	}
	if c.ObfProfile != "" && c.ObfProfile != "none" {
		w.Obf = c.ObfProfile
		w.Key = c.ObfKey
		w.TimingMs = c.ObfTimingMs
	}

	raw, err := json.Marshal(w)
	if err != nil {
		return ""
	}
	return prefix + base64.RawURLEncoding.EncodeToString(raw)
}

// IsLink: строка - share-ссылка freeturn:// или freeturnx://.
func IsLink(s string) bool {
	return strings.HasPrefix(s, scheme) || strings.HasPrefix(s, schemeMulti)
}

func firstNonEmpty(first string, rest []string) string {
	if first != "" || len(rest) == 0 {
		return first
	}
	return rest[0]
}

type KCP struct {
	NoDelay    int  `json:"nodelay"`
	Interval   int  `json:"interval"`
	Resend     int  `json:"resend"`
	NC         int  `json:"nc"`
	SndWnd     int  `json:"sndwnd"`
	RcvWnd     int  `json:"rcvwnd"`
	MTU        int  `json:"mtu"`
	ACKNoDelay bool `json:"acknodelay"`
}
