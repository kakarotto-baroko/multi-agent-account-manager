package main

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/tg"
)

// mediaTypeOf 只标媒体类型，不下载媒体本体。
func mediaTypeOf(media tg.MessageMediaClass) string {
	switch v := media.(type) {
	case nil, *tg.MessageMediaEmpty:
		return ""
	case *tg.MessageMediaPhoto:
		return "photo"
	case *tg.MessageMediaDocument:
		if v.Voice {
			return "voice"
		}
		if v.Round {
			return "video_note"
		}
		if v.Video {
			return "video"
		}
		if doc, ok := v.Document.(*tg.Document); ok {
			for _, attr := range doc.Attributes {
				switch a := attr.(type) {
				case *tg.DocumentAttributeSticker:
					return "sticker"
				case *tg.DocumentAttributeAnimated:
					return "animation"
				case *tg.DocumentAttributeVideo:
					if a.RoundMessage {
						return "video_note"
					}
					return "video"
				case *tg.DocumentAttributeAudio:
					if a.Voice {
						return "voice"
					}
					return "audio"
				}
			}
			if strings.HasPrefix(doc.MimeType, "image/") {
				return "photo"
			}
			if strings.HasPrefix(doc.MimeType, "video/") {
				return "video"
			}
			if strings.HasPrefix(doc.MimeType, "audio/") {
				return "audio"
			}
		}
		return "document"
	case *tg.MessageMediaGeo, *tg.MessageMediaGeoLive:
		return "geo"
	case *tg.MessageMediaVenue:
		return "venue"
	case *tg.MessageMediaContact:
		return "contact"
	case *tg.MessageMediaWebPage:
		return "webpage"
	case *tg.MessageMediaPoll:
		return "poll"
	case *tg.MessageMediaDice:
		return "dice"
	case *tg.MessageMediaGame:
		return "game"
	case *tg.MessageMediaInvoice:
		return "invoice"
	case *tg.MessageMediaStory:
		return "story"
	case *tg.MessageMediaGiveaway, *tg.MessageMediaGiveawayResults:
		return "giveaway"
	case *tg.MessageMediaPaidMedia:
		return "paid_media"
	case *tg.MessageMediaToDo:
		return "todo"
	case *tg.MessageMediaVideoStream:
		return "video_stream"
	default:
		return "unsupported"
	}
}

// handleHistory GET /accounts/{id}/history?peer_id=&limit=50&offset_id=0
// offset_id=0 拉最近 limit 条；翻页传当前最旧一条的 id，拉它之前的更早消息。
// 返回 messages 按时间正序（旧→新），next_offset_id 为本批最旧 id（has_more 时用于下一页）。
func (s *server) handleHistory(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	q := r.URL.Query()
	peerID, err := strconv.ParseInt(q.Get("peer_id"), 10, 64)
	if err != nil || peerID == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need peer_id"})
		return
	}
	limit := 50
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			writeJSON(w, 400, map[string]any{"ok": false, "error": "bad limit"})
			return
		}
		limit = n
	}
	if limit > 100 {
		limit = 100
	}
	offsetID := 0
	if v := q.Get("offset_id"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeJSON(w, 400, map[string]any{"ok": false, "error": "bad offset_id"})
			return
		}
		offsetID = n
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	res, err := a.client.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
		Peer:     a.peers.inputPeer(peerID),
		OffsetID: offsetID,
		Limit:    limit,
	})
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var rawMessages []tg.MessageClass
	var users []tg.UserClass
	var chats []tg.ChatClass
	count := -1
	switch v := res.(type) {
	case *tg.MessagesMessages:
		rawMessages, users, chats = v.Messages, v.Users, v.Chats
		count = len(rawMessages)
	case *tg.MessagesMessagesSlice:
		rawMessages, users, chats, count = v.Messages, v.Users, v.Chats, v.Count
	case *tg.MessagesChannelMessages:
		rawMessages, users, chats, count = v.Messages, v.Users, v.Chats, v.Count
	default:
		writeJSON(w, 502, map[string]any{"ok": false, "error": fmt.Sprintf("unexpected %T", res)})
		return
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
		chatMap[peerIDOfChat(c)] = c
	}

	type historyOut struct {
		ID         int    `json:"id"`
		PeerID     int64  `json:"peer_id"`
		Out        bool   `json:"out"`
		Text       string `json:"text"`
		Date       int    `json:"date"`
		SenderName string `json:"sender_name"`
		MediaType  string `json:"media_type"`
		HasMedia   bool   `json:"has_media"`
		MediaName  string `json:"media_name,omitempty"`
		MediaSize  int64  `json:"media_size,omitempty"`
	}
	out := []historyOut{}
	for _, m := range rawMessages {
		msg, ok := m.(*tg.Message)
		if !ok {
			continue // MessageService 等服务消息跳过
		}
		pid, _ := peerIDOf(msg.PeerID)
		if pid == 0 {
			pid = peerID
		}
		sender := ""
		if from, ok := msg.GetFromID(); ok && from != nil {
			sender = titleOf(from, userMap, chatMap)
		}
		if sender == "" {
			if msg.Out {
				sender = "我"
			} else {
				sender = titleOf(msg.PeerID, userMap, chatMap)
			}
		}
		mediaType := ""
		hasMedia := false
		mediaName := ""
		var mediaSize int64
		if media, ok := msg.GetMedia(); ok {
			mediaType = mediaTypeOf(media)
			hasMedia, mediaName, mediaSize = mediaMetaOf(media)
		}
		out = append(out, historyOut{
			ID: msg.ID, PeerID: pid, Out: msg.Out, Text: msg.Message,
			Date: msg.Date, SenderName: sender, MediaType: mediaType,
			HasMedia: hasMedia, MediaName: mediaName, MediaSize: mediaSize,
		})
	}
	// API 返回新→旧，界面要旧→新
	sort.Slice(out, func(i, j int) bool {
		if out[i].Date != out[j].Date {
			return out[i].Date < out[j].Date
		}
		return out[i].ID < out[j].ID
	})
	nextOffsetID := 0
	if len(out) > 0 {
		nextOffsetID = out[0].ID
	}
	hasMore := len(rawMessages) >= limit
	if count >= 0 && offsetID == 0 && count <= len(rawMessages) {
		hasMore = false
	}
	writeJSON(w, 200, map[string]any{
		"ok": true, "account": a.id, "peer_id": peerID,
		"messages": out, "has_more": hasMore, "next_offset_id": nextOffsetID,
	})
}
