package main

// TG 真实分组（DialogFilter 文件夹）
// GET /accounts/{id}/folders
// 返回 folders[{id,title,emoticon,peer_ids,count}]
// peer_ids = pinned_peers + include_peers + 按 flags 从 dialogs 展开 - exclude_peers

import (
	"net/http"
	"time"

	"github.com/gotd/td/tg"
)

// dialogInfo 一个会话的分类信息，供分组 flags 展开
type dialogInfo struct {
	peerID     int64
	contact    bool // 私聊且是联系人
	nonContact bool // 私聊且非联系人
	bot        bool
	group      bool // 普通群 + 超级群
	broadcast  bool // 频道
	unread     int
	muted      bool
	archived   bool
}

func inputPeerID(p tg.InputPeerClass, selfID int64) (int64, bool) {
	switch v := p.(type) {
	case *tg.InputPeerUser:
		return v.UserID, true
	case *tg.InputPeerChat:
		return v.ChatID, true
	case *tg.InputPeerChannel:
		return v.ChannelID, true
	case *tg.InputPeerSelf:
		if selfID != 0 {
			return selfID, true
		}
	}
	return 0, false
}

// expandFolderPeers 纯逻辑：pinned+include+flags 展开-exclude，去重保序
func expandFolderPeers(f *tg.DialogFilter, dialogs []dialogInfo, selfID int64) []int64 {
	exclude := map[int64]bool{}
	for _, p := range f.ExcludePeers {
		if id, ok := inputPeerID(p, selfID); ok {
			exclude[id] = true
		}
	}
	seen := map[int64]bool{}
	out := []int64{}
	add := func(id int64) {
		if id == 0 || seen[id] || exclude[id] {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	for _, p := range f.PinnedPeers {
		if id, ok := inputPeerID(p, selfID); ok {
			add(id)
		}
	}
	for _, p := range f.IncludePeers {
		if id, ok := inputPeerID(p, selfID); ok {
			add(id)
		}
	}
	for _, d := range dialogs {
		match := (f.Contacts && d.contact) ||
			(f.NonContacts && d.nonContact) ||
			(f.Groups && d.group) ||
			(f.Broadcasts && d.broadcast) ||
			(f.Bots && d.bot)
		if !match {
			continue
		}
		if f.ExcludeMuted && d.muted {
			continue
		}
		if f.ExcludeRead && d.unread == 0 {
			continue
		}
		if f.ExcludeArchived && d.archived {
			continue
		}
		add(d.peerID)
	}
	return out
}

func (s *server) handleFolders(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	res, err := a.client.API().MessagesGetDialogFilters(ctx)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	// 拉 dialogs 做 flags 展开（与 /dialogs 同口径，limit 100）
	infos := []dialogInfo{}
	dres, err := a.client.API().MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{},
		Limit:      100,
	})
	if err == nil {
		var dialogs []tg.DialogClass
		var users []tg.UserClass
		var chats []tg.ChatClass
		switch v := dres.(type) {
		case *tg.MessagesDialogs:
			dialogs, users, chats = v.Dialogs, v.Users, v.Chats
		case *tg.MessagesDialogsSlice:
			dialogs, users, chats = v.Dialogs, v.Users, v.Chats
		}
		a.peers.learn(users, chats)
		userMap := map[int64]*tg.User{}
		for _, u := range users {
			if user, ok := u.(*tg.User); ok {
				userMap[user.ID] = user
			}
		}
		chatMap := map[int64]tg.ChatClass{}
		for _, c := range chats {
			switch c.(type) {
			case *tg.Chat, *tg.Channel:
				chatMap[peerIDOfChat(c)] = c
			}
		}
		now := int(time.Now().Unix())
		for _, d := range dialogs {
			dlg, ok := d.(*tg.Dialog)
			if !ok {
				continue
			}
			id, kind := peerIDOf(dlg.Peer)
			info := dialogInfo{peerID: id, unread: dlg.UnreadCount, archived: dlg.FolderID == 1}
			if dlg.NotifySettings.MuteUntil > now {
				info.muted = true
			}
			switch kind {
			case "user":
				if u, ok := userMap[id]; ok {
					info.bot = u.Bot
					if u.Contact {
						info.contact = true
					} else {
						info.nonContact = true
					}
				} else {
					info.nonContact = true
				}
			case "chat":
				info.group = true
			case "channel":
				if ch, ok := chatMap[id].(*tg.Channel); ok && ch.Megagroup {
					info.group = true
				} else {
					info.broadcast = true
				}
			}
			infos = append(infos, info)
		}
	}

	a.mu.Lock()
	selfID := a.userID
	a.mu.Unlock()

	type folderOut struct {
		ID       int     `json:"id"`
		Title    string  `json:"title"`
		Emoticon string  `json:"emoticon"`
		PeerIDs  []int64 `json:"peer_ids"`
		Count    int     `json:"count"`
	}
	out := []folderOut{}
	for _, fc := range res.Filters {
		switch f := fc.(type) {
		case *tg.DialogFilter:
			// include/pinned 里的 access hash 学进缓存，群发/发送能直接用
			a.peers.learnInputPeers(append(append([]tg.InputPeerClass{}, f.PinnedPeers...), f.IncludePeers...))
			ids := expandFolderPeers(f, infos, selfID)
			out = append(out, folderOut{ID: f.ID, Title: f.Title.Text, Emoticon: f.Emoticon, PeerIDs: ids, Count: len(ids)})
		case *tg.DialogFilterChatlist:
			a.peers.learnInputPeers(append(append([]tg.InputPeerClass{}, f.PinnedPeers...), f.IncludePeers...))
			ids := []int64{}
			seen := map[int64]bool{}
			for _, p := range append(append([]tg.InputPeerClass{}, f.PinnedPeers...), f.IncludePeers...) {
				if id, ok := inputPeerID(p, selfID); ok && !seen[id] {
					seen[id] = true
					ids = append(ids, id)
				}
			}
			out = append(out, folderOut{ID: f.ID, Title: f.Title.Text, Emoticon: f.Emoticon, PeerIDs: ids, Count: len(ids)})
		case *tg.DialogFilterDefault:
			// 「全部聊天」默认分组，界面已有全部，跳过
		}
	}
	writeJSON(w, 200, map[string]any{"ok": true, "account": a.id, "folders": out})
}
