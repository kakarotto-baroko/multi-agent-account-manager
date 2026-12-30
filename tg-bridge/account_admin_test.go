package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func setupAccountDir(t *testing.T, id string) (*server, string) {
	t.Helper()
	t.Chdir(t.TempDir())
	dir := filepath.Join("accounts", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"config.json", "session.json", "meta.json"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	a := loadAccount(id, dir)
	a.status = "online"
	a.username = "someone"
	reg := &registry{accounts: map[string]*account{id: a}}
	return &server{reg: reg}, dir
}

func TestDeleteAccount(t *testing.T) {
	s, dir := setupAccountDir(t, "temp1")
	req := httptest.NewRequest(http.MethodDelete, "/accounts/temp1", nil)
	req.SetPathValue("id", "temp1")
	rec := httptest.NewRecorder()
	s.handleDeleteAccount(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("目录应已删除, stat err=%v", err)
	}
	if s.reg.get("temp1") != nil {
		t.Fatal("注册表应已移除")
	}
	// 再删一次 404
	rec = httptest.NewRecorder()
	s.handleDeleteAccount(rec, req)
	if rec.Code != 404 {
		t.Fatalf("重复删除应 404, got %d", rec.Code)
	}
}

func TestLogoutClearsSession(t *testing.T) {
	s, dir := setupAccountDir(t, "temp1")
	req := httptest.NewRequest(http.MethodPost, "/accounts/temp1/logout", nil)
	req.SetPathValue("id", "temp1")
	rec := httptest.NewRecorder()
	s.handleLogout(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "session.json")); !os.IsNotExist(err) {
		t.Fatal("session.json 应已删除")
	}
	if _, err := os.Stat(filepath.Join(dir, "config.json")); err != nil {
		t.Fatal("config.json 应保留（可重新登录）")
	}
	a := s.reg.get("temp1")
	if a == nil || a.status != "logged_out" || a.username != "" || a.loginState != "idle" {
		t.Fatalf("状态应 logged_out 且身份清空: %+v", a.snapshot())
	}
}
