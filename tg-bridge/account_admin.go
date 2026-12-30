package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// stop 停掉该账号的 gotd client 并等 Run goroutine 退出（幂等）。
// 返回 false 表示超时未退出（调用方决定是否继续）。
func (a *account) stop(timeout time.Duration) bool {
	a.mu.Lock()
	cancel, done := a.cancel, a.done
	a.mu.Unlock()
	if cancel == nil {
		return true
	}
	cancel()
	if done == nil {
		return true
	}
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// clearIdentity 清掉登录身份缓存（退出/删除前用），状态置为给定值。
func (a *account) clearIdentity(status string) {
	a.mu.Lock()
	a.username, a.firstName, a.lastName = "", "", ""
	a.userID, a.selfPhotoID = 0, 0
	a.loginState, a.loginPhone, a.loginHash = "idle", "", ""
	a.status = status
	a.lastErr = ""
	a.peers = newPeerCache()
	a.hub = newHub()
	a.mu.Unlock()
}

// handleLogout POST /accounts/{id}/logout
// gotd AuthLogOut 注销服务端会话 -> 停 client -> 删 session.json。
// 账号目录/meta 保留，状态 logged_out，之后走 login/start 可重新登录。
func (s *server) handleLogout(w http.ResponseWriter, r *http.Request) {
	a := s.resolve(w, r)
	if a == nil {
		return
	}
	warning := ""
	a.mu.Lock()
	running := a.client != nil
	a.mu.Unlock()
	if running {
		if ctx, err := a.waitReady(15 * time.Second); err == nil {
			lctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			_, err := a.client.API().AuthLogOut(lctx)
			cancel()
			if err != nil {
				// 已未登录/会话已失效时 AuthLogOut 也会报错；本地照样清 session
				warning = "服务端注销返回: " + err.Error() + "（本地 session 已清除）"
			}
		} else {
			warning = "连接未就绪，未能通知服务端注销（本地 session 已清除）: " + err.Error()
		}
	}
	if !a.stop(5 * time.Second) {
		warning = strings.TrimSpace(warning + " client 停止超时")
	}
	// client 退出后再删 session，避免 FileStorage 关停时回写
	if err := os.Remove(filepath.Join(a.dir, "session.json")); err != nil && !os.IsNotExist(err) {
		writeJSON(w, 500, map[string]any{"ok": false, "error": "删 session.json 失败: " + err.Error()})
		return
	}
	a.clearIdentity("logged_out")
	fmt.Printf("[%s] 已退出登录\n", a.id)
	out := map[string]any{"ok": true, "state": "logged_out", "account": a.snapshot()}
	if warning != "" {
		out["warning"] = warning
	}
	writeJSON(w, 200, out)
}

// handleDeleteAccount DELETE /accounts/{id}
// 注册表移除 -> 停连接 -> 删 accounts/<id> 整目录。default 同样可删（界面二次确认）。
func (s *server) handleDeleteAccount(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	a := s.reg.get(id)
	if a == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "账号不存在: " + id})
		return
	}
	// 目录安全校验：只删 accounts/ 下以 id 命名的直属目录
	dir := filepath.Clean(a.dir)
	if filepath.Base(dir) != id || filepath.Base(filepath.Dir(dir)) != "accounts" {
		writeJSON(w, 500, map[string]any{"ok": false, "error": "账号目录异常，拒绝删除: " + dir})
		return
	}
	s.reg.mu.Lock()
	delete(s.reg.accounts, id)
	remaining := len(s.reg.accounts)
	s.reg.mu.Unlock()

	stopped := a.stop(5 * time.Second)
	var err error
	for i := 0; i < 5; i++ { // Windows 下文件句柄释放可能慢，短重试
		if err = os.RemoveAll(dir); err == nil {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if err != nil {
		// 目录没删干净：账号已从注册表移除，报 500 让界面提示手动清理
		writeJSON(w, 500, map[string]any{"ok": false,
			"error": fmt.Sprintf("账号已停用但目录删除失败（%s）: %v", dir, err)})
		return
	}
	fmt.Printf("[%s] 账号已删除（剩余 %d 个）\n", id, remaining)
	out := map[string]any{"ok": true, "deleted": id, "remaining": remaining}
	if !stopped {
		out["warning"] = "client 停止超时，目录已删除"
	}
	writeJSON(w, 200, out)
}
