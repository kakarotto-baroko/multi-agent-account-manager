package main

// 群发引擎：只发传入的已有会话 peer_id，队列后台逐个发送，随机抖动间隔，
// 连续失败熔断，取消/失败重发。接口:
//   POST /accounts/{id}/broadcast {peer_ids:[],peer_names:{id:title},text,interval_min_sec,interval_max_sec,rest_every,rest_min_sec,rest_max_sec,fail_limit}
//   text 支持 {name}=会话标题、{a|b|c}=随机变体
//   GET  /accounts/{id}/broadcast/{task_id}
//   POST /accounts/{id}/broadcast/{task_id}/cancel
//   POST /accounts/{id}/broadcast/{task_id}/retry

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/tg"
)

type broadcastFailure struct {
	PeerID int64  `json:"peer_id"`
	Error  string `json:"error"`
}

type broadcastTask struct {
	mu         sync.Mutex
	id         string
	account    *account
	peerIDs    []int64
	peerNames  map[int64]string
	text       string
	minSec     int
	maxSec     int
	restEvery  int
	restMinSec int
	restMaxSec int
	failLimit  int
	scheduleAt int64 // unix 秒，0=立即
	photoName  string
	photoData  []byte
	status     string // scheduled|running|done|cancelled|failed
	sent       int
	failures   []broadcastFailure
	cancel     context.CancelFunc
}

var (
	broadcastMu    sync.Mutex
	broadcastTasks = map[string]*broadcastTask{}
	broadcastSeq   int
)

func (t *broadcastTask) snapshot() map[string]any {
	t.mu.Lock()
	defer t.mu.Unlock()
	fails := t.failures
	if fails == nil {
		fails = []broadcastFailure{}
	}
	return map[string]any{
		"ok": true, "task_id": t.id, "status": t.status,
		"total": len(t.peerIDs), "sent": t.sent,
		"failed": len(t.failures), "failures": fails,
		"rest_every": t.restEvery, "rest_min_sec": t.restMinSec, "rest_max_sec": t.restMaxSec,
		"fail_limit": t.failLimit, "schedule_at": t.scheduleAt, "has_photo": len(t.photoData) > 0,
	}
}

func (t *broadcastTask) run(peerIDs []int64) {
	ctx, cancel := context.WithCancel(context.Background())
	t.mu.Lock()
	t.cancel = cancel
	if t.scheduleAt > time.Now().Unix() {
		t.status = "scheduled"
	} else {
		t.status = "running"
	}
	t.mu.Unlock()
	defer cancel()
	if wait := time.Until(time.Unix(t.scheduleAt, 0)); t.scheduleAt > 0 && wait > 0 {
		select {
		case <-ctx.Done():
			t.mu.Lock()
			t.status = "cancelled"
			t.mu.Unlock()
			return
		case <-time.After(wait):
		}
		t.mu.Lock()
		t.status = "running"
		t.mu.Unlock()
	}

	consecutiveFail := 0
	for i, peerID := range peerIDs {
		select {
		case <-ctx.Done():
			t.mu.Lock()
			t.status = "cancelled"
			t.mu.Unlock()
			return
		default:
		}
		if i > 0 {
			wait := t.minSec
			if t.maxSec > t.minSec {
				wait += rand.Intn(t.maxSec - t.minSec + 1)
			}
			// 每发 N 条休息一次（休息替代本轮普通间隔，取较大者避免叠加过长）
			if t.restEvery > 0 && i%t.restEvery == 0 {
				rest := t.restMinSec
				if t.restMaxSec > t.restMinSec {
					rest += rand.Intn(t.restMaxSec - t.restMinSec + 1)
				}
				if rest > wait {
					wait = rest
				}
			}
			if wait > 0 {
				select {
				case <-ctx.Done():
					t.mu.Lock()
					t.status = "cancelled"
					t.mu.Unlock()
					return
				case <-time.After(time.Duration(wait) * time.Second):
				}
			}
		}
		err := t.sendOne(peerID)
		t.mu.Lock()
		if err != nil {
			t.failures = append(t.failures, broadcastFailure{PeerID: peerID, Error: err.Error()})
			consecutiveFail++
		} else {
			t.sent++
			consecutiveFail = 0
		}
		t.mu.Unlock()
		if t.failLimit > 0 && consecutiveFail >= t.failLimit { // 熔断（可配，默认5）
			t.mu.Lock()
			t.status = "failed"
			t.mu.Unlock()
			return
		}
	}
	t.mu.Lock()
	t.status = "done"
	t.mu.Unlock()
}

func (t *broadcastTask) sendOne(peerID int64) error {
	ctx, err := t.account.waitReady(15 * time.Second)
	if err != nil {
		return err
	}
	peer := t.account.peers.inputPeer(peerID)
	if peer == nil {
		return fmt.Errorf("peer %d 未知（先拉一次 dialogs 学习 access hash）", peerID)
	}
	if len(t.photoData) > 0 {
		return t.account.sendPhoto(ctx, peer, t.photoName, t.photoData, t.renderText(peerID))
	}
	_, err = t.account.client.API().MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
		Peer: peer, Message: t.renderText(peerID), RandomID: time.Now().UnixNano(),
	})
	return err
}

var spintaxRe = regexp.MustCompile(`\{([^{}]*\|[^{}]*)\}`)

func (t *broadcastTask) renderText(peerID int64) string {
	name := ""
	if t.peerNames != nil {
		name = t.peerNames[peerID]
	}
	if name == "" && t.account != nil && t.account.peers != nil {
		name = t.account.peers.title(peerID)
	}
	text := strings.ReplaceAll(t.text, "{name}", name)
	// 随机变体 {a|b|c}：每位收件人随机选一（{name} 已先替换，不会被误伤）
	for {
		loc := spintaxRe.FindStringSubmatchIndex(text)
		if loc == nil {
			break
		}
		inner := text[loc[2]:loc[3]]
		opts := strings.Split(inner, "|")
		text = text[:loc[0]] + opts[rand.Intn(len(opts))] + text[loc[1]:]
	}
	return text
}

func (s *server) handleBroadcastCreate(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	var req struct {
		PeerIDs        []int64           `json:"peer_ids"`
		PeerNames      map[string]string `json:"peer_names"`
		Text           string            `json:"text"`
		IntervalMinSec int               `json:"interval_min_sec"`
		IntervalMaxSec int               `json:"interval_max_sec"`
		RestEvery      int               `json:"rest_every"`
		RestMinSec     int               `json:"rest_min_sec"`
		RestMaxSec     int               `json:"rest_max_sec"`
		FailLimit      *int              `json:"fail_limit"`
		ScheduleAt     int64             `json:"schedule_at"`
		PhotoToken     string            `json:"photo_token"`
	}
	if err := decodeBody(r, &req); err != nil || len(req.PeerIDs) == 0 || (req.Text == "" && req.PhotoToken == "") {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {peer_ids:[], text}（带图时 text 可空作 caption）"})
		return
	}
	var photo storedPhoto
	if req.PhotoToken != "" {
		p, ok := takePhoto(a.id, req.PhotoToken)
		if !ok {
			writeJSON(w, 400, map[string]any{"ok": false, "error": "photo_token 无效（先 upload-photo）"})
			return
		}
		photo = p
	}
	if req.IntervalMinSec < 0 {
		req.IntervalMinSec = 0
	}
	if req.IntervalMaxSec < req.IntervalMinSec {
		req.IntervalMaxSec = req.IntervalMinSec
	}
	if req.RestEvery < 0 {
		req.RestEvery = 0
	}
	if req.RestMinSec < 0 {
		req.RestMinSec = 0
	}
	if req.RestMaxSec < req.RestMinSec {
		req.RestMaxSec = req.RestMinSec
	}
	failLimit := 5
	if req.FailLimit != nil {
		failLimit = *req.FailLimit
	}
	peerNames := map[int64]string{}
	for k, v := range req.PeerNames {
		if id, err := strconv.ParseInt(k, 10, 64); err == nil {
			peerNames[id] = v
		}
	}
	broadcastMu.Lock()
	broadcastSeq++
	id := fmt.Sprintf("bc-%d-%d", time.Now().Unix(), broadcastSeq)
	task := &broadcastTask{
		id: id, account: a, peerIDs: req.PeerIDs, peerNames: peerNames, text: req.Text,
		minSec: req.IntervalMinSec, maxSec: req.IntervalMaxSec,
		restEvery: req.RestEvery, restMinSec: req.RestMinSec, restMaxSec: req.RestMaxSec,
		failLimit: failLimit, scheduleAt: req.ScheduleAt,
		photoName: photo.name, photoData: photo.data, status: "running",
	}
	broadcastTasks[a.id+"/"+id] = task
	broadcastMu.Unlock()
	go task.run(req.PeerIDs)
	writeJSON(w, 200, map[string]any{"ok": true, "task_id": id, "total": len(req.PeerIDs), "schedule_at": req.ScheduleAt})
}

func (s *server) findBroadcast(w http.ResponseWriter, r *http.Request) *broadcastTask {
	a := s.resolve(w, r)
	if a == nil {
		return nil
	}
	broadcastMu.Lock()
	task := broadcastTasks[a.id+"/"+r.PathValue("task_id")]
	broadcastMu.Unlock()
	if task == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "task not found"})
		return nil
	}
	return task
}

func (s *server) handleBroadcastStatus(w http.ResponseWriter, r *http.Request) {
	if task := s.findBroadcast(w, r); task != nil {
		writeJSON(w, 200, task.snapshot())
	}
}

func (s *server) handleBroadcastCancel(w http.ResponseWriter, r *http.Request) {
	task := s.findBroadcast(w, r)
	if task == nil {
		return
	}
	task.mu.Lock()
	if task.cancel != nil {
		task.cancel()
	}
	task.mu.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *server) handleBroadcastRetry(w http.ResponseWriter, r *http.Request) {
	task := s.findBroadcast(w, r)
	if task == nil {
		return
	}
	task.mu.Lock()
	if task.status == "running" || task.status == "scheduled" {
		task.mu.Unlock()
		writeJSON(w, 409, map[string]any{"ok": false, "error": "task running"})
		return
	}
	var retryIDs []int64
	for _, f := range task.failures {
		retryIDs = append(retryIDs, f.PeerID)
	}
	task.failures = nil
	task.peerIDs = retryIDs
	task.sent = 0
	task.mu.Unlock()
	if len(retryIDs) == 0 {
		writeJSON(w, 200, map[string]any{"ok": true, "total": 0})
		return
	}
	go task.run(retryIDs)
	writeJSON(w, 200, map[string]any{"ok": true, "task_id": task.id, "total": len(retryIDs)})
}
