// miloco 摄像头控制台（Go 版，单文件 + 嵌入页面，仅标准库）。
//
// miloco 把全部 MIoT 控制能力（总开关/云台/AI检测/巡航/隐私保护/烟火报警...）
// 暴露成了 HTTP API，但没有控制界面。本服务补上：
//   - spec 驱动的控制面板：摄像头有什么能力就渲染什么（页面原样嵌入 page.html）
//   - 实时预览：复用 miloco-hls-bridge 的 HLS 流（未运行则显示提示）
//   - 定时任务：存在本地 JSON，进程内每 30s 调度
//   - 薄代理层：解决浏览器跨域 + token 动态化（每次请求现读 miloco config）
//
// 端点（页面 + API 同源）：
//
//	GET  /                                 控制台页面
//	GET  /api/cameras                      摄像头列表
//	GET  /api/devices/{did}/spec           能力规格（属性+动作）
//	GET  /api/devices/{did}/props          当前全部属性值
//	POST /api/devices/{did}/control        控制（透传 set_property/... /call_action）
//	GET|POST /api/schedules                定时任务列表/新增
//	PATCH|DELETE /api/schedules/{id}       启停/删除定时任务
//	POST /api/schedules/{id}/run           立即执行一次
package main

import (
	"bytes"
	"crypto/rand"
	_ "embed" // 页面模板以 go:embed 嵌入 string 变量
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ---------- 配置（env 与 Python 版同名） ----------

var (
	milocoBase    = strings.TrimRight(envStr("MILOCO_BASE", "http://127.0.0.1:1810"), "/")
	milocoConfig  = envStr("MILOCO_CONFIG", filepath.Join(homeDir(), ".openclaw/miloco/config.json"))
	listenHost    = envStr("CONSOLE_HOST", "0.0.0.0")
	listenPort    = envStr("CONSOLE_PORT", "18190")
	schedulesFile = envStr("CONSOLE_SCHEDULES", filepath.Join(homeDir(), ".local/share/miloco-hls/schedules.json"))
	passFile      = envStr("CONSOLE_PASS_FILE", filepath.Join(homeDir(), ".local/share/miloco-hls/console.pass"))
	consolePass   string
)

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func homeDir() string {
	h, err := os.UserHomeDir()
	if err != nil {
		return "/"
	}
	return h
}

// logf 带时间戳输出（格式对齐 Python 版）
func logf(format string, args ...any) {
	log.SetFlags(0)
	log.Printf("%s %s", time.Now().Format("01-02 15:04:05"), fmt.Sprintf(format, args...))
}

// randomID 生成 n 字节随机数的 base64url 字符串
func randomID(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// ---------- 访问密码与 session ----------
// 优先 CONSOLE_PASS 环境变量；否则读写 CONSOLE_PASS_FILE；都没有则自动生成并落盘

var (
	sessions = map[string]struct{}{}
	sessMu   sync.Mutex
	cookie   = "mcsid"
)

func loadPass() {
	consolePass = os.Getenv("CONSOLE_PASS")
	if consolePass != "" {
		return
	}
	if data, err := os.ReadFile(passFile); err == nil {
		consolePass = strings.TrimSpace(string(data))
	}
	if consolePass == "" {
		consolePass = randomID(6)
		_ = os.MkdirAll(filepath.Dir(passFile), 0o755)
		_ = os.WriteFile(passFile, []byte(consolePass), 0o644)
		logf("已生成访问密码: %s  (存于 %s)", consolePass, passFile)
	}
}

func hasSession(r *http.Request) bool {
	c, err := r.Cookie(cookie)
	if err != nil {
		return false
	}
	sessMu.Lock()
	defer sessMu.Unlock()
	_, ok := sessions[c.Value]
	return ok
}

// auth 中间件：未登录的页面请求跳 /login，API 请求回 401 JSON
func auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if consolePass == "" || r.URL.Path == "/login" {
			next(w, r)
			return
		}
		if hasSession(r) {
			next(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":401,"message":"未登录"}`))
			return
		}
		http.Redirect(w, r, "/login", http.StatusFound)
	}
}

// loginPage 渲染登录页；err 为 true 时显示「密码错误」提示
func loginPage(w http.ResponseWriter, err bool) {
	show := "display:none"
	if err {
		show = "display:block"
	}
	page := strings.Replace(loginHTML, "{{SHOW}}", show, 1)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(page))
}

func hLoginGet(w http.ResponseWriter, r *http.Request) {
	if hasSession(r) {
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	loginPage(w, false)
}

func hLoginPost(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	if r.FormValue("password") == consolePass {
		sid := randomID(32)
		sessMu.Lock()
		sessions[sid] = struct{}{}
		sessMu.Unlock()
		http.SetCookie(w, &http.Cookie{
			Name: cookie, Value: sid, Path: "/",
			MaxAge: 30 * 86400, HttpOnly: true, SameSite: http.SameSiteLaxMode,
		})
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	loginPage(w, true)
}

// ---------- miloco API 薄代理 ----------

func milocoToken() string {
	data, err := os.ReadFile(milocoConfig)
	if err != nil {
		return ""
	}
	var cfg struct {
		Server struct {
			Token string `json:"token"`
		} `json:"server"`
	}
	if json.Unmarshal(data, &cfg) != nil {
		return ""
	}
	return cfg.Server.Token
}

var milocoClient = &http.Client{Timeout: 15 * time.Second}

// milocoReq 转发到 miloco API，把上游状态码和响应体原样回给浏览器；
// 出错统一 502 + JSON。
func milocoReq(w http.ResponseWriter, method, path string, body io.Reader) {
	req, err := http.NewRequest(method, milocoBase+path, body)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"code": -1, "message": "miloco 不可达: " + err.Error()})
		return
	}
	req.Header.Set("Authorization", "Bearer "+milocoToken())
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := milocoClient.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"code": -1, "message": "miloco 不可达: " + err.Error()})
		return
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(data)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// readJSON 读请求体为通用 JSON
func readJSON(r *http.Request) map[string]any {
	var m map[string]any
	data, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(data, &m)
	return m
}

// didString 兼容 did 为字符串或数字
func didString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		return fmt.Sprintf("%d", int64(t))
	case json.Number:
		return t.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

// ---------- 定时任务 ----------

var schedMu sync.Mutex

func loadSchedules() []map[string]any {
	data, err := os.ReadFile(schedulesFile)
	if err != nil {
		return []map[string]any{}
	}
	var items []map[string]any
	if json.Unmarshal(data, &items) != nil {
		return []map[string]any{}
	}
	return items
}

// saveSchedules 原子落盘，中文不转义、两空格缩进（对齐 Python 版格式）
func saveSchedules(items []map[string]any) {
	_ = os.MkdirAll(filepath.Dir(schedulesFile), 0o755)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(items)
	tmp := schedulesFile + ".tmp"
	if os.WriteFile(tmp, buf.Bytes(), 0o644) == nil {
		_ = os.Rename(tmp, schedulesFile)
	}
}

// execSchedule 执行一条定时任务：on/off 即总开关，custom 设任意属性
func execSchedule(sch map[string]any) bool {
	did := didString(sch["did"])
	var body map[string]any
	if sch["action"] == "on" || sch["action"] == "off" {
		body = map[string]any{
			"type": "set_property", "iid": "prop.2.1",
			"value": sch["action"] == "on",
		}
	} else {
		value := any(sch["value"])
		if s, ok := value.(string); ok { // custom 的 value 是 JSON 字符串，尝试解析
			var parsed any
			if json.Unmarshal([]byte(s), &parsed) == nil {
				value = parsed
			}
		}
		iid, _ := sch["iid"].(string)
		body = map[string]any{"type": "set_property", "iid": iid, "value": value}
	}
	payload, _ := json.Marshal(body)
	req, err := http.NewRequest("POST", milocoBase+"/api/miot/devices/"+did+"/control", bytes.NewReader(payload))
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+milocoToken())
	req.Header.Set("Content-Type", "application/json")
	resp, err := milocoClient.Do(req)
	ok := err == nil
	if ok {
		defer resp.Body.Close()
		var out struct {
			Code int `json:"code"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		ok = resp.StatusCode == 200 && out.Code == 0
	}
	action, _ := sch["action"].(string)
	logf("定时 did=%s -> %s %s", did, action, map[bool]string{true: "成功", false: "失败"}[ok])
	return ok
}

// schedulerLoop 每 30s 扫描：今天没跑过且已到点 -> 执行（补跑错过的当日任务）
func schedulerLoop() {
	for {
		func() {
			defer func() {
				if e := recover(); e != nil {
					logf("调度器异常: %v", e)
				}
			}()
			schedMu.Lock()
			defer schedMu.Unlock()
			items := loadSchedules()
			if len(items) == 0 {
				return
			}
			now := time.Now()
			today := now.Format("2006-01-02")
			hm := now.Hour()*60 + now.Minute()
			dirty := false
			for _, sch := range items {
				if en, _ := sch["enabled"].(bool); sch["enabled"] != nil && !en {
					continue
				}
				if lr, _ := sch["last_run"].(string); lr == today {
					continue
				}
				t, _ := sch["time"].(string)
				var th, tm int
				if _, err := fmt.Sscanf(t, "%d:%d", &th, &tm); err != nil {
					continue
				}
				if hm >= th*60+tm {
					ok := execSchedule(sch)
					sch["last_run"] = today
					sch["last_ok"] = ok
					dirty = true
				}
			}
			if dirty {
				saveSchedules(items)
			}
		}()
		time.Sleep(30 * time.Second)
	}
}

// ---------- HTTP 路由 ----------

//go:embed page.html
var pageHTML []byte

func hIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(pageHTML)
}

func hCameras(w http.ResponseWriter, r *http.Request) {
	// 先拿 camera_list，再合并 scope 的 lan_reachable（前端用它挑默认预览）
	req, _ := http.NewRequest("GET", milocoBase+"/api/miot/camera_list", nil)
	req.Header.Set("Authorization", "Bearer "+milocoToken())
	resp, err := milocoClient.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"code": -1, "message": "miloco 不可达: " + err.Error()})
		return
	}
	data, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var body map[string]any
	if json.Unmarshal(data, &body) != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(data)
		return
	}
	if cams, ok := body["data"].([]any); ok && len(cams) > 0 {
		req2, _ := http.NewRequest("GET", milocoBase+"/api/miot/scope/cameras", nil)
		req2.Header.Set("Authorization", "Bearer "+milocoToken())
		if resp2, err := milocoClient.Do(req2); err == nil {
			data2, _ := io.ReadAll(resp2.Body)
			resp2.Body.Close()
			var scope struct {
				Data []map[string]any `json:"data"`
			}
			if json.Unmarshal(data2, &scope) == nil {
				lan := map[string]any{}
				for _, c := range scope.Data {
					lan[didString(c["did"])] = c["lan_reachable"]
				}
				for _, c := range cams {
					if cm, ok := c.(map[string]any); ok {
						cm["lan_reachable"] = lan[didString(cm["did"])]
					}
				}
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_ = json.NewEncoder(w).Encode(body)
}

func hSpec(w http.ResponseWriter, r *http.Request) {
	milocoReq(w, "GET", "/api/miot/devices/"+r.PathValue("did")+"/spec", nil)
}

func hProps(w http.ResponseWriter, r *http.Request) {
	milocoReq(w, "GET", "/api/miot/devices/"+r.PathValue("did")+"/status", nil)
}

func hControl(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	milocoReq(w, "POST", "/api/miot/devices/"+r.PathValue("did")+"/control", bytes.NewReader(body))
}

func hSchedList(w http.ResponseWriter, r *http.Request) {
	schedMu.Lock()
	defer schedMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": loadSchedules()})
}

func hSchedAdd(w http.ResponseWriter, r *http.Request) {
	b := readJSON(r)
	sch := map[string]any{
		"id":       randomID(6), // 8 字符，对齐 uuid4().hex[:8]
		"name":     b["name"],
		"did":      b["did"],
		"time":     b["time"], // "HH:MM"
		"action":   b["action"],
		"iid":      b["iid"],
		"value":    b["value"],
		"enabled":  true,
		"last_run": nil,
	}
	if sch["action"] == nil {
		sch["action"] = "off"
	}
	if sch["name"] == nil {
		sch["name"] = ""
	}
	if sch["iid"] == nil {
		sch["iid"] = ""
	}
	if sch["value"] == nil {
		sch["value"] = ""
	}
	schedMu.Lock()
	items := append(loadSchedules(), sch)
	saveSchedules(items)
	schedMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": sch})
}

func hSchedPatch(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	b := readJSON(r)
	schedMu.Lock()
	defer schedMu.Unlock()
	items := loadSchedules()
	for _, sch := range items {
		if sch["id"] == id {
			if en, ok := b["enabled"]; ok {
				sch["enabled"], _ = en.(bool)
				sch["last_run"] = nil // 重新启用允许今天再跑
			}
			saveSchedules(items)
			writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": sch})
			return
		}
	}
	writeJSON(w, http.StatusNotFound, map[string]any{"code": 404, "message": "任务不存在"})
}

func hSchedDel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	schedMu.Lock()
	items := loadSchedules()
	kept := items[:0]
	for _, s := range items {
		if s["id"] != id {
			kept = append(kept, s)
		}
	}
	saveSchedules(kept)
	schedMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"code": 0})
}

func hSchedRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	schedMu.Lock()
	var sch map[string]any
	for _, s := range loadSchedules() {
		if s["id"] == id {
			sch = s
			break
		}
	}
	schedMu.Unlock()
	if sch == nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"code": 404, "message": "任务不存在"})
		return
	}
	ok := execSchedule(sch)
	code := 0
	if !ok {
		code = -1
	}
	writeJSON(w, http.StatusOK, map[string]any{"code": code})
}

// ---------- main ----------

//go:embed login.html
var loginHTML string // 登录页模板（{{SHOW}} 处填 display:none/block）

func main() {
	loadPass()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", hIndex)
	mux.HandleFunc("GET /login", hLoginGet)
	mux.HandleFunc("POST /login", hLoginPost)
	mux.HandleFunc("GET /api/cameras", hCameras)
	mux.HandleFunc("GET /api/devices/{did}/spec", hSpec)
	mux.HandleFunc("GET /api/devices/{did}/props", hProps)
	mux.HandleFunc("POST /api/devices/{did}/control", hControl)
	mux.HandleFunc("GET /api/schedules", hSchedList)
	mux.HandleFunc("POST /api/schedules", hSchedAdd)
	mux.HandleFunc("PATCH /api/schedules/{id}", hSchedPatch)
	mux.HandleFunc("DELETE /api/schedules/{id}", hSchedDel)
	mux.HandleFunc("POST /api/schedules/{id}/run", hSchedRun)

	go schedulerLoop()

	logf("控制台: http://%s:%s/  (miloco: %s)", listenHost, listenPort, milocoBase)
	if err := http.ListenAndServe(listenHost+":"+listenPort, auth(mux.ServeHTTP)); err != nil {
		logf("HTTP 服务退出: %v", err)
		os.Exit(1)
	}
}
