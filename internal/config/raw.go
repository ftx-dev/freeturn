package config

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/samosvalishe/free-turn-proxy/internal/provider/workspace"
	"github.com/samosvalishe/free-turn-proxy/internal/transport/kcpmux"
	"github.com/samosvalishe/free-turn-proxy/internal/tunnel"
	"github.com/samosvalishe/free-turn-proxy/internal/uri"
	"github.com/samosvalishe/free-turn-proxy/internal/wire/rtpopus"
)

// raw хранит неразобранные строковые опции до этапа assemble.
type raw struct {
	Turn   string
	Port   string
	Listen string
	Peer   string

	Provider       string
	ProviderOrigin string
	Link           string
	Links          string

	N              int
	StreamsPerCred int
	TelemostPerf   string
	Transport      string
	Mode           string
	Bond           bool

	ObfProfile string
	ObfKey     string
	ObfTiming  time.Duration
	GenObfKey  bool

	VKCookiesFile string
	Platform      string

	DNSMode    string
	DNSServers string

	Debug    bool
	ClientID string
	SubURL   string
	Routes   bool

	TunnelMode   string
	TunnelConfig string
	TunnelMTU    int

	KCP kcpmux.Profile
}

// applyURI применяет параметры freeturn:// поверх raw-опций.
func (r *raw) applyURI(u *uri.Config) {
	override(&r.Provider, u.Provider)
	override(&r.Transport, u.Transport)
	override(&r.Mode, u.Mode)
	r.Bond = r.Bond || u.Bond
	if u.KCP != nil {
		r.KCP = kcpmux.Profile{
			NoDelay:    u.KCP.NoDelay,
			Interval:   u.KCP.Interval,
			Resend:     u.KCP.Resend,
			NC:         u.KCP.NC,
			SndWnd:     u.KCP.SndWnd,
			RcvWnd:     u.KCP.RcvWnd,
			MTU:        u.KCP.MTU,
			ACKNoDelay: u.KCP.ACKNoDelay,
		}
	}
	if u.N > 0 {
		r.N = u.N
	}
	if u.StreamsPerCred > 0 {
		r.StreamsPerCred = u.StreamsPerCred
	}
	override(&r.ObfProfile, u.ObfProfile)
	override(&r.ObfKey, u.ObfKey)

	if u.ObfTimingMs > 0 && u.ObfProfile != "" && u.ObfProfile != string(ObfProfileNone) {
		r.ObfTiming = time.Duration(u.ObfTimingMs) * time.Millisecond
	}

	if u.VKLink != "" && r.Links == "" && r.Link == "" {
		r.Links = u.VKLink
		if len(u.VKLinks) > 1 { // freeturnx://: берём ссылки своего сервиса
			r.Links = strings.Join(linksOfProvider(r.Provider, u.VKLinks), ",")
		}
	}
	override(&r.Peer, u.Peer)
	override(&r.ClientID, u.ClientID)
	override(&r.Listen, u.Listen)
	override(&r.DNSMode, u.DNSMode)
	override(&r.DNSServers, u.DNSServers)
	if u.WGConf != "" {
		r.TunnelMode = "awg"
		r.TunnelConfig = u.WGConf
	}
}

func override[T comparable](dst *T, v T) {
	var zero T
	if v != zero {
		*dst = v
	}
}

func assemble(r raw) (*Client, error) {
	switch r.Transport {
	case TransportTCP, TransportUDP:
	default:
		return nil, fmt.Errorf("invalid -transport value %q: must be %s | %s", r.Transport, TransportTCP, TransportUDP)
	}
	switch r.Mode {
	case ModeUDP, ModeTCP:
	default:
		return nil, fmt.Errorf("invalid -mode value %q: must be %s | %s", r.Mode, ModeUDP, ModeTCP)
	}
	provider, err := resolveProviderOrigin(r.Provider, r.ProviderOrigin)
	if err != nil {
		return nil, err
	}
	r.Provider = provider
	n := r.N
	if n <= 0 {
		n = DefaultStreams
		if r.Provider == ProviderDirect {
			n = DefaultDirectStreams
		}
	}
	platform := Platform(r.Platform)
	if platform == "" {
		platform = DefaultPlatform
	}
	tunnelMTU := r.TunnelMTU
	if tunnelMTU <= 0 {
		tunnelMTU = tunnel.DefaultMTU
	}

	// Гостевая ссылка VK WorkSpace без -provider-origin: провайдер - workspace.
	providerName := r.Provider
	if providerName == ProviderVK && slices.ContainsFunc(splitCallLinks(r.Links, r.Link, "join/"), workspace.IsInvite) {
		providerName = ProviderWorkspace
	}

	c := &Client{
		TURN: TURNOpts{
			Host:         r.Turn,
			Port:         r.Port,
			TransportUDP: r.Transport == TransportUDP,
			N:            n,
		},
		Obf: ObfOpts{
			Profile: ObfProfile(r.ObfProfile),
			GenKey:  r.GenObfKey,
			Timing:  r.ObfTiming,
		},
		Proxy: ProxyOpts{
			Bond:   r.Bond,
			Mode:   ProxyMode(r.Mode),
			Listen: r.Listen,
			Peer:   r.Peer,
		},
		Provider: ProviderOpts{Name: providerName},
		VK: VKOpts{
			Links:          normalizeCallLinks(providerName, r.Links, r.Link),
			StreamsPerCred: r.StreamsPerCred,
			TelemostPerf:   strings.TrimSpace(r.TelemostPerf),
			CookiesFile:    strings.TrimSpace(r.VKCookiesFile),
			Platform:       platform,
		},
		DNS: DNSOpts{Mode: r.DNSMode},
		Log: LogOpts{Debug: r.Debug},
		KCP: KCPOpts{Profile: r.KCP},
		Tunnel: TunnelOpts{
			Mode:   tunnel.Mode(r.TunnelMode),
			Config: r.TunnelConfig,
			MTU:    tunnelMTU,
		},
		ClientID: r.ClientID,
		SubURL:   r.SubURL,
		Routes:   r.Routes,
	}

	if r.DNSServers != "" {
		c.DNS.Servers = strings.Split(r.DNSServers, ",")
	}

	if c.Obf.GenKey {
		return c, nil
	}
	if err := validateObfProfile(c.Obf.Profile); err != nil {
		return nil, err
	}
	key, err := rtpopus.DecodeKey(c.Obf.Enabled(), r.ObfKey)
	if err != nil {
		return nil, err
	}
	c.Obf.Key = key

	return c, nil
}

// resolveProviderOrigin выбирает реле-провайдер по сервису звонков (-provider-origin vk.ru | ok.ru).
// Origin относится только к режиму реле: вместе с -provider direct это ошибка.
func resolveProviderOrigin(provider, origin string) (string, error) {
	origin = strings.ToLower(strings.TrimSpace(origin))
	if origin == "" {
		return provider, nil
	}
	var p string
	switch origin {
	case OriginVK:
		p = ProviderVK
	case OriginOK:
		p = ProviderOK
	case OriginTelemost:
		p = ProviderTelemost
	case OriginWorkspace:
		p = ProviderWorkspace
	default:
		return "", fmt.Errorf("invalid -provider-origin value %q: must be %s | %s | %s | %s", origin, OriginVK, OriginOK, OriginTelemost, OriginWorkspace)
	}
	if provider == ProviderDirect {
		return "", fmt.Errorf("-provider-origin %s requires relay mode, not -provider %s", origin, ProviderDirect)
	}
	return p, nil
}

// normalizeCallLinks извлекает код звонка из ссылок в зависимости от провайдера:
// VK - .../call/join/<code>, OK - .../joincall/<code>.
func normalizeCallLinks(provider, links, link string) []string {
	sep := "join/"
	switch provider {
	case ProviderOK:
		sep = "joincall/"
	case ProviderTelemost:
		sep = "/j/"
	}
	return splitCallLinks(links, link, sep)
}

// linksOfProvider - ссылки на звонки сервиса provider (по домену). Голый код и ссылку
// неизвестного домена оставляем: сервис по ним не определить.
func linksOfProvider(provider string, links []string) []string {
	var out []string
	for _, l := range links {
		host := l
		if u, err := url.Parse(strings.TrimSpace(l)); err == nil && u.Host != "" {
			host = strings.ToLower(u.Hostname())
		} else {
			out = append(out, l)
			continue
		}
		var p string
		switch {
		case host == "ok.ru" || strings.HasSuffix(host, ".ok.ru") || strings.HasSuffix(host, "odnoklassniki.ru"):
			p = ProviderOK
		case strings.HasPrefix(host, "telemost.yandex.") || strings.HasPrefix(host, "telemost.360.yandex."):
			p = ProviderTelemost
		case host == workspace.InviteHost:
			p = ProviderWorkspace
		case host == "vk.com" || host == "vk.ru" || strings.HasSuffix(host, ".vk.com") || strings.HasSuffix(host, ".vk.ru"):
			p = ProviderVK
		}
		if p == "" || p == provider {
			out = append(out, l)
		}
	}
	if len(out) == 0 {
		return links[:1]
	}
	return out
}

// normalizeVKLinks извлекает join-код звонка VK из URL или строки кода.
func normalizeVKLinks(links, link string) []string {
	return splitCallLinks(links, link, "join/")
}

func splitCallLinks(links, link, sep string) []string {
	items := strings.Split(links, ",")
	if len(items) == 1 && items[0] == "" {
		items = []string{link}
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if workspace.IsInvite(item) {
			out = append(out, item)
			continue
		}
		parts := strings.Split(item, sep)
		code := parts[len(parts)-1]
		if idx := strings.IndexAny(code, "/?#"); idx != -1 {
			code = code[:idx]
		}
		if code != "" {
			out = append(out, code)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
