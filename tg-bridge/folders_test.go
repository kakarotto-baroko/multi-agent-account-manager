package main

import (
	"reflect"
	"testing"

	"github.com/gotd/td/tg"
)

func TestExpandFolderPeers(t *testing.T) {
	dialogs := []dialogInfo{
		{peerID: 1, contact: true},
		{peerID: 2, nonContact: true},
		{peerID: 3, group: true},
		{peerID: 4, broadcast: true},
		{peerID: 5, bot: true, nonContact: true},
		{peerID: 6, group: true, muted: true},
		{peerID: 7, contact: true, unread: 3},
	}
	// include 9 + 联系人展开(1,7) - exclude 7
	f := &tg.DialogFilter{
		Contacts:     true,
		IncludePeers: []tg.InputPeerClass{&tg.InputPeerUser{UserID: 9}},
		ExcludePeers: []tg.InputPeerClass{&tg.InputPeerUser{UserID: 7}},
	}
	if got, want := expandFolderPeers(f, dialogs, 100), []int64{9, 1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("contacts: got %v want %v", got, want)
	}
	// 群组+频道，排除静音
	f2 := &tg.DialogFilter{Groups: true, Broadcasts: true, ExcludeMuted: true}
	if got, want := expandFolderPeers(f2, dialogs, 100), []int64{3, 4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("groups+broadcasts: got %v want %v", got, want)
	}
	// bots + pinned self
	f3 := &tg.DialogFilter{Bots: true, PinnedPeers: []tg.InputPeerClass{&tg.InputPeerSelf{}}}
	if got, want := expandFolderPeers(f3, dialogs, 100), []int64{100, 5}; !reflect.DeepEqual(got, want) {
		t.Fatalf("bots+self: got %v want %v", got, want)
	}
	// exclude_read：联系人里只留未读
	f4 := &tg.DialogFilter{Contacts: true, ExcludeRead: true}
	if got, want := expandFolderPeers(f4, dialogs, 100), []int64{7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("exclude_read: got %v want %v", got, want)
	}
}
