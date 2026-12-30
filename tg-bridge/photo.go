package main

// 图片发送：
//   POST /accounts/{id}/send-photo  multipart: peer_id, caption, photo(file)
//   POST /accounts/{id}/upload-photo multipart: photo(file) -> {photo_token}
//        群发带图：先 upload-photo 拿 token，再 broadcast {photo_token} 逐个发（caption=text 渲染后）

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
)

type storedPhoto struct {
	name string
	data []byte
}

var (
	photoMu    sync.Mutex
	photoStore = map[string]storedPhoto{}
	photoSeq   int
)

const maxPhotoBytes = 20 << 20 // 20MB

func readPhotoPart(w http.ResponseWriter, r *http.Request) (string, []byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxPhotoBytes+(1<<20))
	if err := r.ParseMultipartForm(maxPhotoBytes); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "multipart 解析失败（图片限 20MB）: " + err.Error()})
		return "", nil, false
	}
	f, hdr, err := r.FormFile("photo")
	if err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need photo file"})
		return "", nil, false
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxPhotoBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxPhotoBytes {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "图片为空或超过 20MB"})
		return "", nil, false
	}
	ct := http.DetectContentType(data)
	if !strings.HasPrefix(ct, "image/") {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "只支持图片文件，当前类型 " + ct})
		return "", nil, false
	}
	name := hdr.Filename
	if name == "" {
		name = "photo.jpg"
	}
	return name, data, true
}

// sendPhoto 上传并发送单图（caption 可空）。每次调用重新上传，群发逐个发。
func (a *account) sendPhoto(ctx context.Context, peer tg.InputPeerClass, name string, data []byte, caption string) error {
	up := uploader.NewUploader(a.client.API())
	file, err := up.FromBytes(ctx, name, data)
	if err != nil {
		return fmt.Errorf("上传图片失败: %w", err)
	}
	_, err = a.client.API().MessagesSendMedia(ctx, &tg.MessagesSendMediaRequest{
		Peer:     peer,
		Media:    &tg.InputMediaUploadedPhoto{File: file},
		Message:  caption,
		RandomID: time.Now().UnixNano(),
	})
	return err
}

func (s *server) handleSendPhoto(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	name, data, ok := readPhotoPart(w, r)
	if !ok {
		return
	}
	peerID, _ := strconv.ParseInt(r.FormValue("peer_id"), 10, 64)
	if peerID == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need peer_id"})
		return
	}
	peer := a.peers.inputPeer(peerID)
	if peer == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": fmt.Sprintf("peer %d 未知（先拉一次 dialogs）", peerID)})
		return
	}
	ctx, err := a.waitReady(30 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if err := a.sendPhoto(ctx, peer, name, data, r.FormValue("caption")); err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *server) handleUploadPhoto(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	name, data, ok := readPhotoPart(w, r)
	if !ok {
		return
	}
	photoMu.Lock()
	photoSeq++
	token := fmt.Sprintf("ph-%d-%d", time.Now().Unix(), photoSeq)
	photoStore[a.id+"/"+token] = storedPhoto{name: name, data: data}
	photoMu.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true, "photo_token": token, "bytes": len(data)})
}

func takePhoto(accountID, token string) (storedPhoto, bool) {
	photoMu.Lock()
	defer photoMu.Unlock()
	p, ok := photoStore[accountID+"/"+token]
	return p, ok
}
