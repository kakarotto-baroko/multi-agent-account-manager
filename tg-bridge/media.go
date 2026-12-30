package main

// 媒体查看+发送：
//   GET  /accounts/{id}/media?peer_id=&msg_id=  下载消息媒体（photo/video/voice/audio/document/sticker/animation）
//        缓存 accounts/<id>/media/<peer>_<msg>.<ext>，命中直接返回（ServeContent 支持 Range，视频可拖进度）
//   POST /accounts/{id}/send-file multipart: peer_id, caption, file(file)
//        图片走 sendPhoto，其余 InputMediaUploadedDocument（限 50MB）

import (
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/telegram/downloader"
	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
)

const (
	maxMediaDownloadBytes = 200 << 20 // 下载上限 200MB
	maxSendFileBytes      = 50 << 20  // 发送上限 50MB（内存上传）
)

// mediaInfoOf 从消息媒体提取下载位置/类型/文件名/大小；不可下载返回 ok=false。
func mediaInfoOf(media tg.MessageMediaClass) (loc tg.InputFileLocationClass, mimeType, fileName string, size int64, ok bool) {
	switch v := media.(type) {
	case *tg.MessageMediaPhoto:
		photo, isPhoto := v.Photo.(*tg.Photo)
		if !isPhoto {
			return nil, "", "", 0, false
		}
		bestType := ""
		var bestArea, bestSize int
		for _, s := range photo.Sizes {
			if ps, isSize := s.(*tg.PhotoSize); isSize {
				if area := ps.W * ps.H; area > bestArea || (area == bestArea && ps.Size > bestSize) {
					bestArea, bestSize, bestType = area, ps.Size, ps.Type
				}
			}
		}
		if bestType == "" {
			return nil, "", "", 0, false
		}
		return &tg.InputPhotoFileLocation{
			ID: photo.ID, AccessHash: photo.AccessHash,
			FileReference: photo.FileReference, ThumbSize: bestType,
		}, "image/jpeg", "photo.jpg", int64(bestSize), true
	case *tg.MessageMediaDocument:
		doc, isDoc := v.Document.(*tg.Document)
		if !isDoc {
			return nil, "", "", 0, false
		}
		name := ""
		for _, attr := range doc.Attributes {
			if fn, isFn := attr.(*tg.DocumentAttributeFilename); isFn {
				name = fn.FileName
			}
		}
		if name == "" {
			name = "file" + extForMime(doc.MimeType)
		}
		return &tg.InputDocumentFileLocation{
			ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileReference,
		}, doc.MimeType, name, doc.Size, true
	}
	return nil, "", "", 0, false
}

func extForMime(mimeType string) string {
	switch strings.ToLower(strings.Split(mimeType, ";")[0]) {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "video/mp4":
		return ".mp4"
	case "video/quicktime":
		return ".mov"
	case "video/webm":
		return ".webm"
	case "audio/ogg":
		return ".ogg"
	case "audio/mpeg":
		return ".mp3"
	case "audio/mp4", "audio/x-m4a":
		return ".m4a"
	case "audio/wav", "audio/x-wav":
		return ".wav"
	case "application/pdf":
		return ".pdf"
	case "application/zip":
		return ".zip"
	}
	if exts, err := mime.ExtensionsByType(mimeType); err == nil && len(exts) > 0 {
		return exts[0]
	}
	return ".bin"
}

// mediaMetaOf history/SSE 用：has_media + 文件名 + 大小（不下载）。
func mediaMetaOf(media tg.MessageMediaClass) (hasMedia bool, name string, size int64) {
	_, _, name, size, ok := mediaInfoOf(media)
	return ok, name, size
}

// fetchMessage 按 peer 类型拉单条消息（频道走 channels.getMessages）。
func (a *account) fetchMessage(ctx context.Context, peerID int64, msgID int) (*tg.Message, error) {
	peer := a.peers.inputPeer(peerID)
	var res tg.MessagesMessagesClass
	var err error
	if ch, isChan := peer.(*tg.InputPeerChannel); isChan {
		res, err = a.client.API().ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
			Channel: &tg.InputChannel{ChannelID: ch.ChannelID, AccessHash: ch.AccessHash},
			ID:      []tg.InputMessageClass{&tg.InputMessageID{ID: msgID}},
		})
	} else {
		res, err = a.client.API().MessagesGetMessages(ctx, []tg.InputMessageClass{&tg.InputMessageID{ID: msgID}})
	}
	if err != nil {
		return nil, err
	}
	var raw []tg.MessageClass
	switch v := res.(type) {
	case *tg.MessagesMessages:
		raw = v.Messages
	case *tg.MessagesMessagesSlice:
		raw = v.Messages
	case *tg.MessagesChannelMessages:
		raw = v.Messages
	default:
		return nil, fmt.Errorf("unexpected %T", res)
	}
	for _, m := range raw {
		if msg, isMsg := m.(*tg.Message); isMsg && msg.ID == msgID {
			return msg, nil
		}
	}
	return nil, fmt.Errorf("消息 %d 不存在", msgID)
}

func serveMediaFile(w http.ResponseWriter, r *http.Request, path string) {
	f, err := os.Open(path)
	if err != nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "媒体缓存不存在"})
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.Size() == 0 {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "媒体缓存为空"})
		return
	}
	ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(path)))
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", "public, max-age=86400")
	http.ServeContent(w, r, filepath.Base(path), st.ModTime(), f)
}

func (s *server) handleMedia(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	q := r.URL.Query()
	peerID, err1 := strconv.ParseInt(q.Get("peer_id"), 10, 64)
	msgID, err2 := strconv.Atoi(q.Get("msg_id"))
	if err1 != nil || peerID == 0 || err2 != nil || msgID <= 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need peer_id & msg_id"})
		return
	}
	mediaDir := filepath.Join(a.dir, "media")
	prefix := fmt.Sprintf("%d_%d", peerID, msgID)
	if entries, err := os.ReadDir(mediaDir); err == nil {
		for _, e := range entries {
			if !e.IsDir() && strings.HasPrefix(e.Name(), prefix+".") && !strings.HasSuffix(e.Name(), ".tmp") {
				serveMediaFile(w, r, filepath.Join(mediaDir, e.Name()))
				return
			}
		}
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	msg, err := a.fetchMessage(ctx, peerID, msgID)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": "拉消息失败: " + err.Error()})
		return
	}
	media, has := msg.GetMedia()
	if !has {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "这条消息没有媒体"})
		return
	}
	loc, mimeType, fileName, size, ok := mediaInfoOf(media)
	if !ok {
		writeJSON(w, 415, map[string]any{"ok": false, "error": "这类媒体不支持下载: " + mediaTypeOf(media)})
		return
	}
	if size > maxMediaDownloadBytes {
		writeJSON(w, 413, map[string]any{"ok": false, "error": fmt.Sprintf("媒体 %dMB 超过下载上限 200MB", size>>20)})
		return
	}
	ext := strings.ToLower(filepath.Ext(fileName))
	if ext == "" || len(ext) > 10 {
		ext = extForMime(mimeType)
	}
	if err := os.MkdirAll(mediaDir, 0o755); err != nil {
		writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	finalPath := filepath.Join(mediaDir, prefix+ext)
	tmpPath := finalPath + ".tmp"
	dlCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if _, err := downloader.NewDownloader().Download(a.client.API(), loc).WithSize(size).ToPath(dlCtx, tmpPath); err != nil {
		_ = os.Remove(tmpPath)
		writeJSON(w, 502, map[string]any{"ok": false, "error": "媒体下载失败: " + err.Error()})
		return
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	serveMediaFile(w, r, finalPath)
}

// sendDocument 上传并发送文件（视频/音频/文档）。
func (a *account) sendDocument(ctx context.Context, peer tg.InputPeerClass, name string, data []byte, caption string) error {
	up := uploader.NewUploader(a.client.API())
	file, err := up.FromBytes(ctx, name, data)
	if err != nil {
		return fmt.Errorf("上传文件失败: %w", err)
	}
	mimeType := mime.TypeByExtension(strings.ToLower(filepath.Ext(name)))
	if mimeType == "" {
		mimeType = http.DetectContentType(data)
	}
	_, err = a.client.API().MessagesSendMedia(ctx, &tg.MessagesSendMediaRequest{
		Peer: peer,
		Media: &tg.InputMediaUploadedDocument{
			File:       file,
			MimeType:   mimeType,
			Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: name}},
		},
		Message:  caption,
		RandomID: time.Now().UnixNano(),
	})
	return err
}

func (s *server) handleSendFile(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxSendFileBytes+(1<<20))
	if err := r.ParseMultipartForm(8 << 20); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "multipart 解析失败（文件限 50MB）: " + err.Error()})
		return
	}
	f, hdr, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need file"})
		return
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSendFileBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxSendFileBytes {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "文件为空或超过 50MB"})
		return
	}
	peerID, _ := strconv.ParseInt(r.FormValue("peer_id"), 10, 64)
	if peerID == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need peer_id"})
		return
	}
	peer := a.peers.inputPeer(peerID)
	name := hdr.Filename
	if name == "" {
		name = "file.bin"
	}
	ctx, err := a.waitReady(30 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	upCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	caption := r.FormValue("caption")
	if strings.HasPrefix(http.DetectContentType(data), "image/") {
		err = a.sendPhoto(upCtx, peer, name, data, caption)
	} else {
		err = a.sendDocument(upCtx, peer, name, data, caption)
	}
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "name": name, "bytes": len(data)})
}
