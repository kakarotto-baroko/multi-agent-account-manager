// tg-bridge: Telegram 协议桥常驻服务（多账号版）
// 用法: tg-bridge serve [socks5://127.0.0.1:端口]   （参数为默认代理，各账号 meta.json 的 proxy 优先）
// 目录结构: accounts/<id>/{config.json,session.json,meta.json}
//
//	meta.json: {"name":"备注名","proxy":"socks5://127.0.0.1:端口"}
//
// 兼容旧单账号: 同目录 config.json+session.json 启动时自动迁移为 accounts/default
// HTTP 127.0.0.1:18890:
//
//	GET  /health
//	GET  /accounts                              账号列表
//	POST /accounts {name,proxy,api_id?,api_hash?} 新建账号，返回 id；零账号新装带 api 对建 config，缺了回 need_api
//	GET  /accounts/{id}/me|dialogs|updates(SSE)
//	GET  /accounts/{id}/history?peer_id=&limit=50&offset_id=0
//	GET  /accounts/{id}/media?peer_id=&msg_id=  下载消息媒体（缓存 accounts/<id>/media/）
//	POST /accounts/{id}/send-file multipart: peer_id, caption, file（图片/文件，限 50MB）
//	GET  /accounts/{id}/folders                 TG 真实分组（DialogFilter）
//	POST /accounts/{id}/send {peer_id|username,text}
//	POST /accounts/{id}/login/start {phone}     发验证码
//	POST /accounts/{id}/login/code {code}       输验证码（可能返回 need_password）
//	POST /accounts/{id}/login/password {password}
//	POST /accounts/{id}/logout                 退出登录（清 session，目录保留，可重新登录）
//	DELETE /accounts/{id}                      删除账号（停连接+删 accounts/<id> 目录）
//	POST /translate {text,from,to}              翻译网关（Google 免费接口，429/失败切 MyMemory 备用+本地缓存，from 可空=auto）
//	旧接口 /me /dialogs /send /updates 指向 default 账号
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"golang.org/x/net/proxy"
)

type Config struct {
	APIPairs []struct {
		APIID   int    `json:"api_id"`
		APIHash string `json:"api_hash"`
	} `json:"api_pairs"`
	Proxy string `json:"proxy"`
}

type Meta struct {
	Name     string `json:"name"`
	Proxy    string `json:"proxy"`
	ProxySet bool   `json:"proxy_set,omitempty"` // true=proxy 已明确指定（空=直连，不回退默认代理）
}

// normalizeProxy 把界面旧别名映射为 socks URL；未知别名原样返回交校验报错
func normalizeProxy(v string) string {
	switch strings.TrimSpace(v) {
	case "us-hy2":
		return "socks5://127.0.0.1:10808"
	case "direct":
		return ""
	default:
		return strings.TrimSpace(v)
	}
}

// validateProxy 空=直连合法；非空必须是 socks5://host:port
func validateProxy(v string) error {
	if v == "" {
		return nil
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "socks5" && u.Scheme != "socks5h") || u.Hostname() == "" || u.Port() == "" {
		return fmt.Errorf("代理格式无效: %q（应为 socks5://127.0.0.1:端口，或留空直连）", v)
	}
	return nil
}

// ---- SSE 事件广播 ----
type hub struct {
	mu   sync.Mutex
	subs map[chan []byte]struct{}
}

func newHub() *hub { return &hub{subs: map[chan []byte]struct{}{}} }

func (h *hub) publish(ev any) {
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- data:
		default:
		}
	}
}

func (h *hub) subscribe() chan []byte {
	ch := make(chan []byte, 64)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *hub) unsubscribe(ch chan []byte) {
	h.mu.Lock()
	delete(h.subs, ch)
	h.mu.Unlock()
}

// ---- peer access hash 缓存 ----
type peerCache struct {
	mu     sync.Mutex
	users  map[int64]int64
	chans  map[int64]int64
	titles map[int64]string
	photos map[int64]int64
}

func newPeerCache() *peerCache {
	return &peerCache{users: map[int64]int64{}, chans: map[int64]int64{}, titles: map[int64]string{}, photos: map[int64]int64{}}
}

func (p *peerCache) learn(users []tg.UserClass, chats []tg.ChatClass) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, u := range users {
		if user, ok := u.(*tg.User); ok {
			p.users[user.ID] = user.AccessHash
			name := user.FirstName
			if user.LastName != "" {
				if name != "" {
					name += " "
				}
				name += user.LastName
			}
			if name == "" {
				name = user.Username
			}
			if name != "" {
				p.titles[user.ID] = name
			}
			if ph, ok := user.Photo.(*tg.UserProfilePhoto); ok && ph.PhotoID != 0 {
				p.photos[user.ID] = ph.PhotoID
			}
		}
	}
	for _, c := range chats {
		switch ch := c.(type) {
		case *tg.Channel:
			p.chans[ch.ID] = ch.AccessHash
			if ch.Title != "" {
				p.titles[ch.ID] = ch.Title
			}
			if ph, ok := ch.Photo.(*tg.ChatPhoto); ok && ph.PhotoID != 0 {
				p.photos[ch.ID] = ph.PhotoID
			}
		case *tg.Chat:
			if ch.Title != "" {
				p.titles[ch.ID] = ch.Title
			}
			if ph, ok := ch.Photo.(*tg.ChatPhoto); ok && ph.PhotoID != 0 {
				p.photos[ch.ID] = ph.PhotoID
			}
		}
	}
}

// learnInputPeers 从分组 include/pinned 的 InputPeer 学 access hash
func (p *peerCache) learnInputPeers(peers []tg.InputPeerClass) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, peer := range peers {
		switch v := peer.(type) {
		case *tg.InputPeerUser:
			if v.AccessHash != 0 {
				p.users[v.UserID] = v.AccessHash
			}
		case *tg.InputPeerChannel:
			if v.AccessHash != 0 {
				p.chans[v.ChannelID] = v.AccessHash
			}
		}
	}
}

func (p *peerCache) inputPeer(peerID int64) tg.InputPeerClass {
	p.mu.Lock()
	defer p.mu.Unlock()
	if h, ok := p.users[peerID]; ok {
		return &tg.InputPeerUser{UserID: peerID, AccessHash: h}
	}
	if h, ok := p.chans[peerID]; ok {
		return &tg.InputPeerChannel{ChannelID: peerID, AccessHash: h}
	}
	return &tg.InputPeerChat{ChatID: peerID}
}

func (p *peerCache) photoID(peerID int64) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.photos[peerID]
}

func (p *peerCache) title(peerID int64) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.titles[peerID]
}

func peerIDOf(peer tg.PeerClass) (int64, string) {
	switch v := peer.(type) {
	case *tg.PeerUser:
		return v.UserID, "user"
	case *tg.PeerChat:
		return v.ChatID, "chat"
	case *tg.PeerChannel:
		return v.ChannelID, "channel"
	}
	return 0, "unknown"
}

func titleOf(peer tg.PeerClass, users map[int64]*tg.User, chats map[int64]tg.ChatClass) string {
	id, kind := peerIDOf(peer)
	switch kind {
	case "user":
		if u, ok := users[id]; ok {
			name := strings.TrimSpace(u.FirstName + " " + u.LastName)
			if name == "" {
				name = u.Username
			}
			return name
		}
	default:
		if c, ok := chats[id]; ok {
			switch v := c.(type) {
			case *tg.Chat:
				return v.Title
			case *tg.Channel:
				return v.Title
			}
		}
	}
	return fmt.Sprintf("%s:%d", kind, id)
}

// ---- 账号 ----
type account struct {
	id   string
	dir  string
	meta Meta

	mu          sync.Mutex
	client      *telegram.Client
	hub         *hub
	peers       *peerCache
	status      string // connecting|online|unauthenticated|error|offline
	username    string
	firstName   string
	lastName    string
	userID      int64
	selfPhotoID int64
	lastErr     string
	starting    bool          // start 进行中，防并发重复启动
	ready       chan struct{} // client.Run 回调进入后关闭
	done        chan struct{} // client.Run goroutine 退出后关闭（stop 等它）
	runCtx      context.Context
	cancel      context.CancelFunc
	// 登录状态机
	loginState string // idle|code_sent|password_needed|done
	loginPhone string
	loginHash  string
}

func (a *account) snapshot() map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	return map[string]any{
		"id": a.id, "name": a.meta.Name, "username": a.username,
		"first_name": a.firstName, "last_name": a.lastName,
		"user_id": a.userID, "status": a.status, "online": a.status == "online",
		"proxy": a.meta.Proxy, "login_state": a.loginState, "error": a.lastErr,
	}
}

func (a *account) setStatus(status, errMsg string) {
	a.mu.Lock()
	a.status = status
	a.lastErr = errMsg
	a.mu.Unlock()
}

// start 启动该账号的 gotd client（幂等）
func (a *account) start(defaultProxy string) error {
	a.mu.Lock()
	if a.client != nil || a.starting {
		a.mu.Unlock()
		return nil
	}
	a.starting = true
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.starting = false
		a.mu.Unlock()
	}()

	data, err := os.ReadFile(filepath.Join(a.dir, "config.json"))
	if err != nil {
		a.setStatus("error", "读 config.json 失败: "+err.Error())
		return err
	}
	var c Config
	if err := json.Unmarshal(data, &c); err != nil || len(c.APIPairs) == 0 {
		a.setStatus("error", "config.json 无 api_pairs")
		return fmt.Errorf("config.json 无 api_pairs")
	}
	proxyStr := normalizeProxy(a.meta.Proxy)
	if !a.meta.ProxySet && proxyStr == "" {
		proxyStr = normalizeProxy(defaultProxy)
	}
	if !a.meta.ProxySet && proxyStr == "" {
		proxyStr = normalizeProxy(c.Proxy)
	}
	if err := validateProxy(proxyStr); err != nil {
		a.setStatus("error", err.Error())
		return err
	}

	opts := telegram.Options{
		SessionStorage: &session.FileStorage{Path: filepath.Join(a.dir, "session.json")},
		UpdateHandler:  telegram.UpdateHandlerFunc(a.onUpdate),
	}
	if proxyStr != "" {
		u, err := url.Parse(proxyStr)
		if err != nil || u.Host == "" {
			a.setStatus("error", "代理参数无效: "+proxyStr)
			return fmt.Errorf("代理参数无效: %s", proxyStr)
		}
		var authInfo *proxy.Auth
		if u.User != nil {
			pw, _ := u.User.Password()
			authInfo = &proxy.Auth{User: u.User.Username(), Password: pw}
		}
		dialer, err := proxy.SOCKS5("tcp", u.Host, authInfo, proxy.Direct)
		if err != nil {
			a.setStatus("error", "SOCKS5 初始化失败: "+err.Error())
			return err
		}
		cd := dialer.(proxy.ContextDialer)
		opts.Resolver = dcs.Plain(dcs.PlainOptions{Dial: cd.DialContext})
	} else {
		d := &net.Dialer{}
		opts.Resolver = dcs.Plain(dcs.PlainOptions{Dial: d.DialContext})
	}

	a.mu.Lock()
	a.hub = newHub()
	a.peers = newPeerCache()
	a.ready = make(chan struct{})
	a.done = make(chan struct{})
	done := a.done
	a.status = "connecting"
	a.client = telegram.NewClient(c.APIPairs[0].APIID, c.APIPairs[0].APIHash, opts)
	ctx, cancel := context.WithCancel(context.Background())
	a.cancel = cancel
	a.mu.Unlock()

	go func() {
		defer close(done)
		err := a.client.Run(ctx, func(ctx context.Context) error {
			a.mu.Lock()
			a.runCtx = ctx
			close(a.ready)
			a.mu.Unlock()
			a.refreshSelf(ctx)
			<-ctx.Done()
			return ctx.Err()
		})
		a.mu.Lock()
		a.client = nil
		a.runCtx = nil
		a.cancel = nil
		if a.status != "error" {
			a.status = "offline"
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			a.lastErr = err.Error()
			a.status = "error"
		}
		a.mu.Unlock()
		fmt.Printf("[%s] client 退出: %v\n", a.id, err)
	}()
	return nil
}

func (a *account) refreshSelf(ctx context.Context) {
	me, err := a.client.Self(ctx)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil {
		a.status = "unauthenticated"
		a.lastErr = ""
		return
	}
	a.status = "online"
	a.username = me.Username
	a.firstName = me.FirstName
	a.lastName = me.LastName
	a.userID = me.ID
	if ph, ok := me.Photo.(*tg.UserProfilePhoto); ok {
		a.selfPhotoID = ph.PhotoID
	}
	a.lastErr = ""
	a.loginState = "done"
	fmt.Printf("[%s] 已登录 @%s (id=%d)\n", a.id, me.Username, me.ID)
}

// waitReady 等 client 连接就绪，返回 runCtx
func (a *account) waitReady(timeout time.Duration) (context.Context, error) {
	a.mu.Lock()
	ready, client := a.ready, a.client
	a.mu.Unlock()
	if client == nil || ready == nil {
		return nil, fmt.Errorf("账号未启动")
	}
	select {
	case <-ready:
	case <-time.After(timeout):
		return nil, fmt.Errorf("连接超时（检查代理）")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.runCtx == nil {
		return nil, fmt.Errorf("连接已断开: %s", a.lastErr)
	}
	return a.runCtx, nil
}

func (a *account) onUpdate(ctx context.Context, u tg.UpdatesClass) error {
	emit := func(msg *tg.Message) {
		peerID, kind := peerIDOf(msg.PeerID)
		mediaType := ""
		hasMedia := false
		mediaName := ""
		var mediaSize int64
		if media, ok := msg.GetMedia(); ok {
			mediaType = mediaTypeOf(media)
			hasMedia, mediaName, mediaSize = mediaMetaOf(media)
		}
		a.hub.publish(map[string]any{
			"type": "new_message", "account": a.id, "id": msg.ID, "peer_id": peerID, "kind": kind,
			"text": msg.Message, "date": msg.Date, "out": msg.Out,
			"media_type": mediaType, "has_media": hasMedia,
			"media_name": mediaName, "media_size": mediaSize,
		})
	}
	var updates []tg.UpdateClass
	var users []tg.UserClass
	var chats []tg.ChatClass
	switch v := u.(type) {
	case *tg.Updates:
		updates, users, chats = v.Updates, v.Users, v.Chats
	case *tg.UpdatesCombined:
		updates, users, chats = v.Updates, v.Users, v.Chats
	case *tg.UpdateShortMessage:
		a.hub.publish(map[string]any{
			"type": "new_message", "account": a.id, "id": v.ID, "peer_id": v.UserID, "kind": "user",
			"text": v.Message, "date": v.Date, "out": v.Out,
		})
		return nil
	case *tg.UpdateShortChatMessage:
		a.hub.publish(map[string]any{
			"type": "new_message", "account": a.id, "id": v.ID, "peer_id": v.ChatID, "kind": "chat",
			"text": v.Message, "date": v.Date, "out": v.Out,
		})
		return nil
	default:
		return nil
	}
	a.peers.learn(users, chats)
	for _, upd := range updates {
		switch v := upd.(type) {
		case *tg.UpdateNewMessage:
			if msg, ok := v.Message.(*tg.Message); ok {
				emit(msg)
			}
		case *tg.UpdateNewChannelMessage:
			if msg, ok := v.Message.(*tg.Message); ok {
				emit(msg)
			}
		}
	}
	return nil
}

// ---- 账号注册表 ----
type registry struct {
	mu           sync.Mutex
	accounts     map[string]*account
	defaultProxy string
}

func (r *registry) get(id string) *account {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.accounts[id]
}

func (r *registry) list() []*account {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*account, 0, len(r.accounts))
	for _, a := range r.accounts {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

func loadAccount(id, dir string) *account {
	a := &account{id: id, dir: dir, status: "offline", loginState: "idle",
		hub: newHub(), peers: newPeerCache()}
	if data, err := os.ReadFile(filepath.Join(dir, "meta.json")); err == nil {
		_ = json.Unmarshal(data, &a.meta)
	}
	if a.meta.Name == "" {
		a.meta.Name = id
	}
	return a
}

// migrateLegacy 旧单账号 config.json+session.json -> accounts/default
func migrateLegacy(defaultProxy string) {
	if _, err := os.Stat("config.json"); err != nil {
		return
	}
	if _, err := os.Stat(filepath.Join("accounts", "default", "config.json")); err == nil {
		return // 已迁移
	}
	dir := filepath.Join("accounts", "default")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fmt.Println("迁移建目录失败:", err)
		return
	}
	for _, f := range []string{"config.json", "session.json"} {
		data, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, f), data, 0o600); err != nil {
			fmt.Println("迁移写", f, "失败:", err)
			return
		}
		_ = os.Remove(f)
	}
	meta := Meta{Name: "default", Proxy: defaultProxy}
	data, _ := json.MarshalIndent(meta, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "meta.json"), data, 0o600)
	fmt.Println("旧单账号已迁移为 accounts/default")
}

func scanAccounts() map[string]*account {
	out := map[string]*account{}
	entries, err := os.ReadDir("accounts")
	if err != nil {
		return out
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join("accounts", e.Name())
		if _, err := os.Stat(filepath.Join(dir, "config.json")); err != nil {
			continue
		}
		out[e.Name()] = loadAccount(e.Name(), dir)
	}
	return out
}

// ---- HTTP ----
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func decodeBody(r *http.Request, v any) error {
	defer r.Body.Close()
	return json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(v)
}

type server struct{ reg *registry }

func (s *server) resolve(w http.ResponseWriter, r *http.Request) *account {
	id := r.PathValue("id")
	if id == "" {
		id = "default"
	}
	a := s.reg.get(id)
	if a == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "账号不存在: " + id})
		return nil
	}
	return a
}

func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"ok": true, "service": "tg-bridge", "time": time.Now().Unix(),
		"accounts": len(s.reg.list())})
}

func (s *server) handleListAccounts(w http.ResponseWriter, r *http.Request) {
	out := []map[string]any{}
	for _, a := range s.reg.list() {
		out = append(out, a.snapshot())
	}
	writeJSON(w, 200, map[string]any{"ok": true, "accounts": out})
}

var idSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

func (s *server) handleCreateAccount(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name    string `json:"name"`
		Proxy   string `json:"proxy"`
		APIID   int    `json:"api_id"`
		APIHash string `json:"api_hash"`
	}
	if err := decodeBody(r, &req); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {name,proxy}"})
		return
	}
	req.Proxy = normalizeProxy(req.Proxy)
	if err := validateProxy(req.Proxy); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	req.APIHash = strings.TrimSpace(req.APIHash)
	if (req.APIID != 0) != (req.APIHash != "") {
		writeJSON(w, 400, map[string]any{"ok": false, "need_api": true, "error": "api_id 和 api_hash 要成对填（my.telegram.org 申请，只存本地）"})
		return
	}
	if req.APIID < 0 || (req.APIHash != "" && len(req.APIHash) < 16) {
		writeJSON(w, 400, map[string]any{"ok": false, "need_api": true, "error": "api_id/api_hash 格式不对，核对 my.telegram.org 申请到的值"})
		return
	}
	if req.Name == "" {
		req.Name = "account"
	}
	base := strings.Trim(idSanitizer.ReplaceAllString(req.Name, "-"), "-")
	if base == "" {
		base = "account"
	}
	id := base
	s.reg.mu.Lock()
	for i := 2; s.reg.accounts[id] != nil; i++ {
		id = fmt.Sprintf("%s-%d", base, i)
	}
	s.reg.mu.Unlock()

	// 先定 config 再建目录，缺 api 时不留空账号目录。
	// 传入 api_id/api_hash 优先（新装零账号走这条，只存本地 config.json）；
	// 没传则从任一现有账号复制 api_pairs；都没有回 need_api 让界面补填。
	var cfgData []byte
	if req.APIID != 0 {
		cfg := Config{Proxy: req.Proxy}
		cfg.APIPairs = append(cfg.APIPairs, struct {
			APIID   int    `json:"api_id"`
			APIHash string `json:"api_hash"`
		}{APIID: req.APIID, APIHash: req.APIHash})
		cfgData, _ = json.MarshalIndent(cfg, "", "  ")
	} else {
		for _, a := range s.reg.list() {
			if data, err := os.ReadFile(filepath.Join(a.dir, "config.json")); err == nil {
				cfgData = data
				break
			}
		}
	}
	if cfgData == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "need_api": true, "error": "首次新建需填 api_id/api_hash（my.telegram.org 申请，只存本地）"})
		return
	}
	dir := filepath.Join("accounts", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), cfgData, 0o600); err != nil {
		writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	meta := Meta{Name: req.Name, Proxy: req.Proxy, ProxySet: true}
	data, _ := json.MarshalIndent(meta, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "meta.json"), data, 0o600)

	a := loadAccount(id, dir)
	s.reg.mu.Lock()
	s.reg.accounts[id] = a
	s.reg.mu.Unlock()
	// 异步启动：不阻塞 HTTP 返回；start 本身只做配置解析+起 goroutine，
	// 连接在后台进行，登录步 waitReady 等就绪。超时仅防 start 意外卡死。
	done := make(chan error, 1)
	go func() { done <- a.start(s.reg.defaultProxy) }()
	select {
	case err := <-done:
		if err != nil {
			writeJSON(w, 200, map[string]any{"ok": true, "id": id, "warning": "账号已创建但启动失败: " + err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "id": id, "warning": "账号已创建，正在后台连接，填手机号发验证码即可"})
	case <-time.After(3 * time.Second):
		writeJSON(w, 200, map[string]any{"ok": true, "id": id, "warning": "账号已创建，连接较慢仍在后台启动，稍等再发验证码"})
	}
}

func (s *server) handleMe(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	me, err := a.client.Self(ctx)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{
		"ok": true, "account": a.id, "id": me.ID, "username": me.Username,
		"first_name": me.FirstName, "last_name": me.LastName, "phone": me.Phone,
	})
}

func (s *server) handleDialogs(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	res, err := a.client.API().MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{},
		Limit:      100,
	})
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var dialogs []tg.DialogClass
	var messages []tg.MessageClass
	var users []tg.UserClass
	var chats []tg.ChatClass
	switch v := res.(type) {
	case *tg.MessagesDialogs:
		dialogs, messages, users, chats = v.Dialogs, v.Messages, v.Users, v.Chats
	case *tg.MessagesDialogsSlice:
		dialogs, messages, users, chats = v.Dialogs, v.Messages, v.Users, v.Chats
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
		switch c.(type) {
		case *tg.Chat, *tg.Channel:
			chatMap[peerIDOfChat(c)] = c
		}
	}
	msgByID := map[int]*tg.Message{}
	for _, m := range messages {
		if msg, ok := m.(*tg.Message); ok {
			msgByID[msg.ID] = msg
		}
	}
	type dialogOut struct {
		ID          int64  `json:"id"`
		Kind        string `json:"kind"`
		Title       string `json:"title"`
		Unread      int    `json:"unread"`
		LastMessage string `json:"last_message"`
		LastDate    int    `json:"last_date"`
	}
	out := []dialogOut{}
	for _, d := range dialogs {
		dlg, ok := d.(*tg.Dialog)
		if !ok {
			continue
		}
		id, kind := peerIDOf(dlg.Peer)
		item := dialogOut{ID: id, Kind: kind, Title: titleOf(dlg.Peer, userMap, chatMap), Unread: dlg.UnreadCount}
		if msg, ok := msgByID[dlg.TopMessage]; ok {
			item.LastMessage = msg.Message
			item.LastDate = msg.Date
		}
		out = append(out, item)
	}
	writeJSON(w, 200, map[string]any{"ok": true, "account": a.id, "dialogs": out})
}

func peerIDOfChat(c tg.ChatClass) int64 {
	switch v := c.(type) {
	case *tg.Chat:
		return v.ID
	case *tg.Channel:
		return v.ID
	}
	return 0
}

func (s *server) handleSend(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	var req struct {
		PeerID   int64  `json:"peer_id"`
		Username string `json:"username"`
		Text     string `json:"text"`
	}
	if err := decodeBody(r, &req); err != nil || req.Text == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {peer_id|username, text}"})
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var peer tg.InputPeerClass
	if req.Username != "" {
		res, err := a.client.API().ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{
			Username: strings.TrimPrefix(req.Username, "@"),
		})
		if err != nil {
			writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		a.peers.learn(res.Users, res.Chats)
		for _, u := range res.Users {
			if user, ok := u.(*tg.User); ok {
				peer = &tg.InputPeerUser{UserID: user.ID, AccessHash: user.AccessHash}
			}
		}
		if peer == nil {
			for _, c := range res.Chats {
				if ch, ok := c.(*tg.Channel); ok {
					peer = &tg.InputPeerChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash}
				}
			}
		}
		if peer == nil {
			writeJSON(w, 404, map[string]any{"ok": false, "error": "username not found"})
			return
		}
	} else if req.PeerID != 0 {
		peer = a.peers.inputPeer(req.PeerID)
	} else {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need peer_id or username"})
		return
	}
	_, err = a.client.API().MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
		Peer: peer, Message: req.Text, RandomID: time.Now().UnixNano(),
	})
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *server) handleUpdates(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, 500, map[string]any{"ok": false, "error": "no flusher"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch := a.hub.subscribe()
	defer a.hub.unsubscribe(ch)
	fmt.Fprintf(w, ": connected account=%s\n\n", a.id)
	flusher.Flush()
	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case data := <-ch:
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", data)
			flusher.Flush()
		case <-ticker.C:
			fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

// ---- 登录状态机 ----
func (s *server) handleLoginStart(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	var req struct {
		Phone string `json:"phone"`
	}
	if err := decodeBody(r, &req); err != nil || req.Phone == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {phone}"})
		return
	}
	if err := a.start(s.reg.defaultProxy); err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	ctx, err := a.waitReady(30 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	sent, err := a.client.Auth().SendCode(ctx, req.Phone, auth.SendCodeOptions{})
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	sc, ok := sent.(*tg.AuthSentCode)
	if !ok {
		writeJSON(w, 502, map[string]any{"ok": false, "error": fmt.Sprintf("unexpected sent code %T", sent)})
		return
	}
	a.mu.Lock()
	a.loginState = "code_sent"
	a.loginPhone = req.Phone
	a.loginHash = sc.PhoneCodeHash
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true, "state": "code_sent"})
}

func (s *server) handleLoginCode(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	var req struct {
		Code string `json:"code"`
	}
	if err := decodeBody(r, &req); err != nil || req.Code == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {code}"})
		return
	}
	a.mu.Lock()
	phone, hash, state := a.loginPhone, a.loginHash, a.loginState
	a.mu.Unlock()
	if state != "code_sent" {
		writeJSON(w, 409, map[string]any{"ok": false, "error": "先调 login/start，当前状态 " + state})
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	_, err = a.client.Auth().SignIn(ctx, phone, req.Code, hash)
	if errors.Is(err, auth.ErrPasswordAuthNeeded) {
		a.mu.Lock()
		a.loginState = "password_needed"
		a.mu.Unlock()
		writeJSON(w, 200, map[string]any{"ok": true, "state": "password_needed", "need_password": true})
		return
	}
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	a.refreshSelf(ctx)
	writeJSON(w, 200, map[string]any{"ok": true, "state": "done", "account": a.snapshot()})
}

func (s *server) handleLoginPassword(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	var req struct {
		Password string `json:"password"`
	}
	if err := decodeBody(r, &req); err != nil || req.Password == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {password}"})
		return
	}
	a.mu.Lock()
	state := a.loginState
	a.mu.Unlock()
	if state != "password_needed" {
		writeJSON(w, 409, map[string]any{"ok": false, "error": "当前状态 " + state + "，不需要密码"})
		return
	}
	ctx, err := a.waitReady(15 * time.Second)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if _, err := a.client.Auth().Password(ctx, req.Password); err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	a.refreshSelf(ctx)
	writeJSON(w, 200, map[string]any{"ok": true, "state": "done", "account": a.snapshot()})
}

// ---- 翻译网关 ----
type translateEntry struct {
	text string
	from string
}

var translateCache = struct {
	sync.Mutex
	m map[string]translateEntry
}{m: map[string]translateEntry{}}

var translateClient = &http.Client{Timeout: 8 * time.Second}

// 全局限速：约 2/s，令牌间隔 500ms 排队
var translateLimiter = struct {
	sync.Mutex
	next time.Time
}{}

func translateWait(ctx context.Context) error {
	translateLimiter.Lock()
	now := time.Now()
	at := translateLimiter.next
	if at.Before(now) {
		at = now
	}
	translateLimiter.next = at.Add(500 * time.Millisecond)
	translateLimiter.Unlock()
	if d := time.Until(at); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// 请求合并：同 key 并发只打一次上游
type translateCall struct {
	done  chan struct{}
	entry translateEntry
	err   error
}

var translateInflight = struct {
	sync.Mutex
	m map[string]*translateCall
}{m: map[string]*translateCall{}}

func translateGoogle(ctx context.Context, text, from, to string) (translateEntry, error) {
	q := url.Values{"client": {"gtx"}, "sl": {from}, "tl": {to}, "dt": {"t"}, "q": {text}}
	endpoint := "https://translate.googleapis.com/translate_a/single?" + q.Encode()
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<uint(attempt-1)) * time.Second
			jitter := time.Duration(rand.Intn(500)) * time.Millisecond
			select {
			case <-time.After(backoff + jitter):
			case <-ctx.Done():
				return translateEntry{}, ctx.Err()
			}
		}
		if err := translateWait(ctx); err != nil {
			return translateEntry{}, err
		}
		hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return translateEntry{}, err
		}
		hreq.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
		resp, err := translateClient.Do(hreq)
		if err != nil {
			lastErr = err
			continue
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			// IP 被限时退避重试无用，立即切备用通道
			return translateEntry{}, fmt.Errorf("translate upstream HTTP %d", resp.StatusCode)
		}
		if resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("translate upstream HTTP %d", resp.StatusCode)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return translateEntry{}, fmt.Errorf("translate upstream HTTP %d", resp.StatusCode)
		}
		var raw []any
		if err := json.Unmarshal(body, &raw); err != nil || len(raw) == 0 {
			return translateEntry{}, fmt.Errorf("translate upstream parse failed")
		}
		segments, ok := raw[0].([]any)
		if !ok || len(segments) == 0 {
			return translateEntry{}, fmt.Errorf("translate upstream empty result")
		}
		var sb strings.Builder
		for _, seg := range segments {
			parts, ok := seg.([]any)
			if !ok || len(parts) == 0 {
				continue
			}
			if t, ok := parts[0].(string); ok {
				sb.WriteString(t)
			}
		}
		translated := sb.String()
		if translated == "" {
			return translateEntry{}, fmt.Errorf("translate upstream empty result")
		}
		detected := from
		if len(raw) > 2 {
			if lang, ok := raw[2].(string); ok && lang != "" {
				detected = lang
			}
		}
		return translateEntry{text: translated, from: detected}, nil
	}
	return translateEntry{}, lastErr
}

// ---- MyMemory 备用通道（免 key，Google 429/失败时切）----

// MyMemory 语言代码映射：不支持 auto，中文需带地区
func myMemoryLang(code string) string {
	switch strings.ToLower(code) {
	case "zh", "zh-hans", "zh-cn":
		return "zh-CN"
	case "zh-hant", "zh-tw", "zh-hk":
		return "zh-TW"
	case "iw":
		return "he"
	case "jw":
		return "jv"
	default:
		return code
	}
}

// auto 时按文字系统粗检测源语言（MyMemory 不支持 auto）
func detectLangByScript(text string) string {
	counts := map[string]int{}
	for _, r := range text {
		switch {
		case r >= 0x4E00 && r <= 0x9FFF:
			counts["zh-CN"]++
		case (r >= 0x3040 && r <= 0x30FF):
			counts["ja"]++
		case r >= 0xAC00 && r <= 0xD7AF:
			counts["ko"]++
		case r >= 0x0400 && r <= 0x04FF:
			counts["ru"]++
		case r >= 0x0600 && r <= 0x06FF:
			counts["ar"]++
		case r >= 0x0590 && r <= 0x05FF:
			counts["he"]++
		case r >= 0x0E00 && r <= 0x0E7F:
			counts["th"]++
		case r >= 0x0900 && r <= 0x097F:
			counts["hi"]++
		case r >= 0x0370 && r <= 0x03FF:
			counts["el"]++
		}
	}
	// 日文含汉字：有假名优先判 ja
	if counts["ja"] > 0 {
		return "ja"
	}
	best, bestN := "en", 0
	for lang, n := range counts {
		if n > bestN {
			best, bestN = lang, n
		}
	}
	return best
}

// MyMemory 单次 q 上限约 500 字符，长文本按句/长度切块
func splitForMyMemory(text string) []string {
	const maxRunes = 450
	runes := []rune(text)
	if len(runes) <= maxRunes {
		return []string{text}
	}
	var chunks []string
	for len(runes) > maxRunes {
		cut := maxRunes
		// 优先在句末/换行处断
		for i := maxRunes - 1; i > maxRunes/2; i-- {
			if strings.ContainsRune(".!?。！？\n", runes[i]) {
				cut = i + 1
				break
			}
		}
		chunks = append(chunks, string(runes[:cut]))
		runes = runes[cut:]
	}
	if len(runes) > 0 {
		chunks = append(chunks, string(runes))
	}
	return chunks
}

func translateMyMemoryChunk(ctx context.Context, text, from, to string) (string, error) {
	q := url.Values{"q": {text}, "langpair": {from + "|" + to}}
	endpoint := "https://api.mymemory.translated.net/get?" + q.Encode()
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<uint(attempt-1)) * time.Second
			jitter := time.Duration(rand.Intn(500)) * time.Millisecond
			select {
			case <-time.After(backoff + jitter):
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		if err := translateWait(ctx); err != nil {
			return "", err
		}
		hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return "", err
		}
		hreq.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
		resp, err := translateClient.Do(hreq)
		if err != nil {
			lastErr = err
			continue
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("mymemory HTTP %d", resp.StatusCode)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("mymemory HTTP %d", resp.StatusCode)
		}
		var raw struct {
			ResponseData struct {
				TranslatedText string `json:"translatedText"`
			} `json:"responseData"`
			ResponseStatus  any    `json:"responseStatus"`
			ResponseDetails string `json:"responseDetails"`
		}
		if err := json.Unmarshal(body, &raw); err != nil {
			return "", fmt.Errorf("mymemory parse failed")
		}
		// responseStatus 可能是数字 200 或字符串 "200"；429=配额用完
		status := fmt.Sprintf("%v", raw.ResponseStatus)
		translated := strings.TrimSpace(raw.ResponseData.TranslatedText)
		if status == "429" || strings.Contains(translated, "MYMEMORY WARNING") ||
			strings.Contains(translated, "QUERY LENGTH LIMIT") ||
			strings.Contains(raw.ResponseDetails, "QUERY LENGTH LIMIT") {
			lastErr = fmt.Errorf("mymemory quota/limit: %s", raw.ResponseDetails)
			continue
		}
		if status != "200" && status != "<nil>" {
			return "", fmt.Errorf("mymemory status %s: %s", status, raw.ResponseDetails)
		}
		if translated == "" {
			return "", fmt.Errorf("mymemory empty result")
		}
		return translated, nil
	}
	return "", lastErr
}

func translateMyMemory(ctx context.Context, text, from, to string) (translateEntry, error) {
	src := from
	if src == "" || src == "auto" {
		src = detectLangByScript(text)
	}
	src = myMemoryLang(src)
	dst := myMemoryLang(to)
	if src == dst {
		return translateEntry{text: text, from: src}, nil
	}
	var sb strings.Builder
	for _, chunk := range splitForMyMemory(text) {
		part, err := translateMyMemoryChunk(ctx, chunk, src, dst)
		if err != nil {
			return translateEntry{}, err
		}
		sb.WriteString(part)
	}
	return translateEntry{text: sb.String(), from: src}, nil
}

// 主通道 Google，失败/429 自动切 MyMemory；缓存/限速/合并在外层保留
func translateUpstream(ctx context.Context, text, from, to string) (translateEntry, error) {
	entry, err := translateGoogle(ctx, text, from, to)
	if err == nil {
		return entry, nil
	}
	if ctx.Err() != nil {
		return translateEntry{}, ctx.Err()
	}
	fallback, ferr := translateMyMemory(ctx, text, from, to)
	if ferr != nil {
		return translateEntry{}, fmt.Errorf("%v; fallback %v", err, ferr)
	}
	return fallback, nil
}

func (s *server) handleTranslate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text string `json:"text"`
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := decodeBody(r, &req); err != nil || req.Text == "" || req.To == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "need {text,from,to}"})
		return
	}
	from := req.From
	if from == "" {
		from = "auto"
	}
	key := from + "|" + req.To + "|" + req.Text
	translateCache.Lock()
	if hit, ok := translateCache.m[key]; ok {
		translateCache.Unlock()
		writeJSON(w, 200, map[string]any{"ok": true, "text": hit.text, "from": hit.from, "cached": true})
		return
	}
	translateCache.Unlock()

	translateInflight.Lock()
	if call, ok := translateInflight.m[key]; ok {
		translateInflight.Unlock()
		select {
		case <-call.done:
		case <-r.Context().Done():
			return
		}
		if call.err != nil {
			writeJSON(w, 502, map[string]any{"ok": false, "error": call.err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "text": call.entry.text, "from": call.entry.from, "cached": true})
		return
	}
	call := &translateCall{done: make(chan struct{})}
	translateInflight.m[key] = call
	translateInflight.Unlock()

	entry, err := translateUpstream(r.Context(), req.Text, from, req.To)
	call.entry, call.err = entry, err
	translateInflight.Lock()
	delete(translateInflight.m, key)
	translateInflight.Unlock()
	close(call.done)
	if err != nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	translateCache.Lock()
	if len(translateCache.m) >= 10000 {
		translateCache.m = map[string]translateEntry{}
	}
	translateCache.m[key] = entry
	translateCache.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true, "text": entry.text, "from": entry.from, "cached": false})
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "serve" {
		fmt.Println("用法: tg-bridge serve [socks5://127.0.0.1:端口]")
		return
	}
	defaultProxy := ""
	if len(os.Args) > 2 {
		defaultProxy = os.Args[2]
	}
	migrateLegacy(defaultProxy)
	reg := &registry{accounts: scanAccounts(), defaultProxy: defaultProxy}
	if len(reg.accounts) == 0 {
		// 账号全删后桥仍要能起（界面空状态）；新建账号带 api_id/api_hash 或复制已有账号 api_pairs
		fmt.Println("accounts/ 下暂无账号，桥以空状态启动")
	}
	for _, a := range reg.list() {
		if err := a.start(defaultProxy); err != nil {
			fmt.Printf("[%s] 启动失败: %v\n", a.id, err)
		}
	}

	s := &server{reg: reg}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /accounts", s.handleListAccounts)
	mux.HandleFunc("POST /accounts", s.handleCreateAccount)
	mux.HandleFunc("GET /accounts/{id}/me", s.handleMe)
	mux.HandleFunc("GET /accounts/{id}/dialogs", s.handleDialogs)
	mux.HandleFunc("GET /accounts/{id}/folders", s.handleFolders)
	mux.HandleFunc("GET /accounts/{id}/history", s.handleHistory)
	mux.HandleFunc("GET /accounts/{id}/avatar", s.handleAvatar)
	mux.HandleFunc("GET /accounts/{id}/peer-avatar", s.handlePeerAvatar)
	mux.HandleFunc("POST /accounts/{id}/send", s.handleSend)
	mux.HandleFunc("POST /accounts/{id}/send-photo", s.handleSendPhoto)
	mux.HandleFunc("GET /accounts/{id}/media", s.handleMedia)
	mux.HandleFunc("POST /accounts/{id}/send-file", s.handleSendFile)
	mux.HandleFunc("POST /accounts/{id}/upload-photo", s.handleUploadPhoto)
	mux.HandleFunc("GET /accounts/{id}/updates", s.handleUpdates)
	mux.HandleFunc("POST /accounts/{id}/login/start", s.handleLoginStart)
	mux.HandleFunc("POST /accounts/{id}/login/code", s.handleLoginCode)
	mux.HandleFunc("POST /accounts/{id}/login/password", s.handleLoginPassword)
	mux.HandleFunc("POST /accounts/{id}/logout", s.handleLogout)
	mux.HandleFunc("DELETE /accounts/{id}", s.handleDeleteAccount)
	mux.HandleFunc("POST /translate", s.handleTranslate)
	mux.HandleFunc("POST /accounts/{id}/broadcast", s.handleBroadcastCreate)
	mux.HandleFunc("GET /accounts/{id}/broadcast/{task_id}", s.handleBroadcastStatus)
	mux.HandleFunc("POST /accounts/{id}/broadcast/{task_id}/cancel", s.handleBroadcastCancel)
	mux.HandleFunc("POST /accounts/{id}/broadcast/{task_id}/retry", s.handleBroadcastRetry)
	// 旧接口指向 default
	mux.HandleFunc("GET /me", s.handleMe)
	mux.HandleFunc("GET /dialogs", s.handleDialogs)
	mux.HandleFunc("POST /send", s.handleSend)
	mux.HandleFunc("GET /updates", s.handleUpdates)

	fmt.Printf("tg-bridge 多账号版启动，账号 %d 个，HTTP 127.0.0.1:18890\n", len(reg.accounts))
	srv := &http.Server{Addr: "127.0.0.1:18890", Handler: corsMiddleware(mux)}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Println("HTTP 服务错误:", err)
		os.Exit(1)
	}
}

// corsMiddleware 允许本地 file:// 界面跨域调用桥接口。
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Private-Network", "true")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
