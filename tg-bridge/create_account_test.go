package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func postCreate(t *testing.T, s *server, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/accounts", strings.NewReader(body))
	rec := httptest.NewRecorder()
	s.handleCreateAccount(rec, req)
	return rec
}

func TestCreateAccountZeroAccountsNeedAPI(t *testing.T) {
	t.Chdir(t.TempDir())
	s := &server{reg: &registry{accounts: map[string]*account{}}}
	rec := postCreate(t, s, `{"name":"first","proxy":""}`)
	if rec.Code != 400 {
		t.Fatalf("零账号无 api 应 400, got %d body=%s", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out["need_api"] != true {
		t.Fatalf("应回 need_api=true: %s", rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join("accounts", "first")); !os.IsNotExist(err) {
		t.Fatal("缺 api 时不应留空账号目录")
	}
}

func TestCreateAccountZeroAccountsWithAPI(t *testing.T) {
	t.Chdir(t.TempDir())
	s := &server{reg: &registry{accounts: map[string]*account{}}}
	rec := postCreate(t, s, `{"name":"first","proxy":"","api_id":123456,"api_hash":"0123456789abcdef0123456789abcdef"}`)
	if rec.Code != 200 {
		t.Fatalf("零账号带 api 应 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	data, err := os.ReadFile(filepath.Join("accounts", "first", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil || len(cfg.APIPairs) != 1 ||
		cfg.APIPairs[0].APIID != 123456 || cfg.APIPairs[0].APIHash != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("config 应含传入 api 对: %s", data)
	}
	if s.reg.get("first") == nil {
		t.Fatal("注册表应有新账号")
	}
	// 只填一半应 need_api
	rec = postCreate(t, s, `{"name":"second","proxy":"","api_id":123456}`)
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "need_api") {
		t.Fatalf("api 只填一半应 400 need_api, got %d body=%s", rec.Code, rec.Body.String())
	}
}
