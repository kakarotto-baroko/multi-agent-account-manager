package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/gotd/td/tg"
)

// downloadPeerPhoto 下载 peer 小头像（Big=false），返回图片字节。
func (a *account) downloadPeerPhoto(ctx context.Context, peer tg.InputPeerClass, photoID int64) ([]byte, error) {
	res, err := a.client.API().UploadGetFile(ctx, &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{Peer: peer, PhotoID: photoID},
		Limit:    512 * 1024,
	})
	if err != nil {
		return nil, err
	}
	switch v := res.(type) {
	case *tg.UploadFile:
		if len(v.Bytes) == 0 {
			return nil, fmt.Errorf("empty avatar")
		}
		return v.Bytes, nil
	default:
		return nil, fmt.Errorf("unexpected %T", res)
	}
}

// serveAvatar 带文件缓存返回头像：缓存文件名含 photoID，换头像自动失效。
func (s *server) serveAvatar(w http.ResponseWriter, r *http.Request, a *account, cacheName string, peer tg.InputPeerClass, photoID int64) {
	if photoID == 0 {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "无头像"})
		return
	}
	cachePath := filepath.Join(a.dir, "avatars", fmt.Sprintf("%s-%d.jpg", cacheName, photoID))
	if data, err := os.ReadFile(cachePath); err == nil && len(data) > 0 {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Header().Set("Cache-Control", "public, max-age=86400")
		_, _ = w.Write(data)
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	data, err := a.downloadPeerPhoto(ctx, peer, photoID)
	if err != nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "头像下载失败: " + err.Error()})
		return
	}
	_ = os.MkdirAll(filepath.Dir(cachePath), 0o755)
	_ = os.WriteFile(cachePath, data, 0o600)
	w.Header().Set("Content-Type", "image/jpeg")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(data)
}

func (s *server) handleAvatar(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	a.mu.Lock()
	photoID := a.selfPhotoID
	a.mu.Unlock()
	if photoID == 0 {
		// 刷新一次 self 再判
		if ctx, err := a.waitReady(15 * time.Second); err == nil {
			a.refreshSelf(ctx)
			a.mu.Lock()
			photoID = a.selfPhotoID
			a.mu.Unlock()
		}
	}
	s.serveAvatar(w, r, a, "self", &tg.InputPeerSelf{}, photoID)
}

func (s *server) handlePeerAvatar(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	peerID, err := strconv.ParseInt(r.URL.Query().Get("peer_id"), 10, 64)
	if err != nil || peerID == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need peer_id"})
		return
	}
	photoID := a.peers.photoID(peerID)
	s.serveAvatar(w, r, a, fmt.Sprintf("peer-%d", peerID), a.peers.inputPeer(peerID), photoID)
}
