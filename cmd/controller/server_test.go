package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zetxqx/review-agent-infra/internal/orchestrator"
	"github.com/zetxqx/review-agent-infra/internal/sandbox"
	"github.com/zetxqx/review-agent-infra/internal/store"
	"github.com/zetxqx/review-agent-infra/internal/telemetry"
	ghvcs "github.com/zetxqx/review-agent-infra/internal/vcs/github"
)

func TestPublicServerBoundsSlowClients(t *testing.T) {
	srv := newPublicServer(":0", http.NewServeMux())
	if srv.ReadHeaderTimeout != 10*time.Second || srv.ReadTimeout != 30*time.Second || srv.WriteTimeout != 30*time.Second || srv.IdleTimeout != 120*time.Second {
		t.Fatalf("public server timeouts = header %v read %v write %v idle %v", srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
}

func TestSandboxServerKeepsStreamingWritesUnbounded(t *testing.T) {
	srv := newSandboxServer(":0", http.NewServeMux())
	if srv.ReadHeaderTimeout != 10*time.Second || srv.IdleTimeout != 120*time.Second {
		t.Fatalf("sandbox server timeouts = header %v idle %v", srv.ReadHeaderTimeout, srv.IdleTimeout)
	}
	if srv.WriteTimeout != 0 {
		t.Fatalf("sandbox server must not cut long SSE responses, got WriteTimeout %v", srv.WriteTimeout)
	}
}

func TestControllerMuxModeGating(t *testing.T) {
	st := store.NewInMemoryStore()
	tel := telemetry.NewRegistry()
	vcs := ghvcs.NewPlugin(ghvcs.Config{StaticToken: "ghs_test", WebhookSecret: []byte("sec")})
	sbx := sandbox.NewLocalProcessRunner("")
	defer sbx.Close()
	orch := orchestrator.New(orchestrator.Config{}, st, vcs, sbx, nil, tel)

	pollSrv := httptest.NewServer(NewControllerMuxForMode(vcs, orch, tel, " poll "))
	defer pollSrv.Close()

	for _, path := range []string{"/healthz", "/metrics"} {
		resp, err := http.Get(pollSrv.URL + path)
		if err != nil {
			t.Fatalf("GET %s in poll mode: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s in poll mode = %d, want 200", path, resp.StatusCode)
		}
	}

	whResp, err := http.Post(pollSrv.URL+"/webhook/github", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST /webhook/github in poll mode: %v", err)
	}
	_ = whResp.Body.Close()
	if whResp.StatusCode != http.StatusNotFound {
		t.Fatalf("POST /webhook/github in poll mode = %d, want 404", whResp.StatusCode)
	}

	whSrv := httptest.NewServer(NewControllerMuxForMode(vcs, orch, tel, "webhook"))
	defer whSrv.Close()

	whEnabledResp, err := http.Post(whSrv.URL+"/webhook/github", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST /webhook/github in webhook mode: %v", err)
	}
	_ = whEnabledResp.Body.Close()
	if whEnabledResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("POST /webhook/github unsigned in webhook mode = %d, want 401", whEnabledResp.StatusCode)
	}
}
