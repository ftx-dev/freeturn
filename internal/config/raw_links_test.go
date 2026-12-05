package config

import (
	"reflect"
	"testing"
)

func TestLinksOfProvider(t *testing.T) {
	links := []string{"https://vk.com/call/join/a", "https://ok.ru/videochat/b", "https://telemost.yandex.ru/j/1", "code123"}
	if got := linksOfProvider(ProviderTelemost, links); !reflect.DeepEqual(got, []string{"https://telemost.yandex.ru/j/1", "code123"}) {
		t.Fatalf("telemost: %v", got)
	}
	if got := linksOfProvider(ProviderOK, links[:1]); !reflect.DeepEqual(got, links[:1]) {
		t.Fatalf("нет своих - берём первую: %v", got)
	}
}

func TestWorkspaceProviderSelection(t *testing.T) {
	if p, err := resolveProviderOrigin(ProviderVK, OriginWorkspace); err != nil || p != ProviderWorkspace {
		t.Fatalf("origin workspace: %q %v", p, err)
	}
	ws := "https://calls.myteam.mail.ru/join/Abc_1"
	if got := linksOfProvider(ProviderWorkspace, []string{"https://vk.com/call/join/a", ws}); !reflect.DeepEqual(got, []string{ws}) {
		t.Fatalf("ссылки workspace: %v", got)
	}
	if got := normalizeCallLinks(ProviderWorkspace, ws, ""); !reflect.DeepEqual(got, []string{ws}) {
		t.Fatalf("ссылка-приглашение остаётся целой: %v", got)
	}
}
