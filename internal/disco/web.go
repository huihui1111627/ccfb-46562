package disco

import (
	"embed"
	"encoding/json"
	"net/http"
	"time"
)

//go:embed web/*
var webFS embed.FS

// WebServer 把模拟状态以 JSON 暴露给网页，并提供暂停/步进控制。
type WebServer struct {
	sim *Sim
	mux *http.ServeMux

	paused bool
	speed  time.Duration // 每个真实 tick 推进的虚拟时长
}

func NewWebServer(sim *Sim) *WebServer {
	ws := &WebServer{sim: sim, speed: 100 * time.Millisecond}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/state", ws.handleState)
	mux.HandleFunc("/api/control", ws.handleControl)
	mux.Handle("/", http.FileServer(http.FS(webFS)))
	ws.mux = mux
	return ws
}

func (ws *WebServer) Handler() http.Handler { return ws.mux }

// Run 启动模拟推进循环：每个真实 50ms 推进一段虚拟时间。
func (ws *WebServer) Run() {
	ticker := time.NewTicker(50 * time.Millisecond)
	for range ticker.C {
		if ws.paused {
			continue
		}
		ws.sim.Step(ws.speed)
	}
}

func (ws *WebServer) handleState(w http.ResponseWriter, r *http.Request) {
	ws.sim.Lock()
	snap := ws.sim.BuildSnapshot()
	ws.sim.Unlock()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(snap)
}

func (ws *WebServer) handleControl(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Action string `json:"action"`
		StepMs int64  `json:"stepMs"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ws.sim.Lock()
	switch req.Action {
	case "pause":
		ws.paused = true
	case "resume":
		ws.paused = false
	case "step":
		ws.paused = true
		ws.sim.sched.RunUntil(ws.sim.sched.Now().Add(time.Duration(req.StepMs) * time.Millisecond))
	case "speed":
		if req.StepMs > 0 {
			ws.speed = time.Duration(req.StepMs) * time.Millisecond
		}
	}
	ws.sim.Unlock()
	w.WriteHeader(http.StatusNoContent)
}
