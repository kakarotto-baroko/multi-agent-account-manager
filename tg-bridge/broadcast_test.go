package main

import "testing"

func TestRenderText(t *testing.T) {
	task := &broadcastTask{text: "{name} {你好|您好}", peerNames: map[int64]string{1: "张三"}}
	for i := 0; i < 20; i++ {
		got := task.renderText(1)
		if got != "张三 你好" && got != "张三 您好" {
			t.Fatalf("unexpected %q", got)
		}
	}
}
