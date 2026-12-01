// miloco WS → HLS 桥接（Go 重写版）。
//
// 把 miloco 后端的摄像头 WebSocket 流（H.264 视频 + Opus/G711 音频）转成
// 标准 HLS，浏览器（hls.js / Safari）或任意 HLS 客户端直接消费。
//
// 端点（与 Python 版 1:1 对齐）
//   /cam/<did>/index.m3u8     音视频流（H.264 + AAC）
//   /audio/<did>/index.m3u8   纯音频流（AAC），供其它程序低开销接入
//   /audio/<did>/stream.ogg   Opus 直通流（零编解码），供 ffmpeg/STT 消费
//   /healthz                  健康检查
//
// 与 Python 版的差异
//   - 音频不再用 PyAV 解码：Opus 包自封装成 Ogg 流喂给 ffmpeg
//     （-f ogg 输入，ffmpeg 自带 opus 解码）；G.711 仍表驱动解码为 PCM
//   - 线程 → goroutine，管道热路径不变（WS 收帧 → 剥头 → 写管道）
//
// 运行：容器内 /app/miloco-hls-bridge，依赖 ffmpeg 在 PATH。
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

// ---------- 配置（env 与 Python 版同名） ----------

var (
	milocoBase   = strings.TrimRight(envStr("MILOCO_BASE", "http://127.0.0.1:1810"), "/")
	milocoConfig = envStr("MILOCO_CONFIG", filepath.Join(homeDir(), ".openclaw/miloco/config.json"))
	listenHost   = envStr("BRIDGE_HOST", "0.0.0.0")
	listenPort   = envStr("BRIDGE_PORT", "18180")
	cacheDir     = envStr("BRIDGE_CACHE", filepath.Join(homeDir(), ".cache/miloco-hls"))
	idleTimeout  = envDur("BRIDGE_IDLE", 60*time.Second)
	channel      = envStr("BRIDGE_CHANNEL", "0")
	ffmpegBin    = envStr("FFMPEG_BIN", "ffmpeg")
	consolePort  = envStr("CONSOLE_PORT", "18190")
	pktsPerPage  = envInt("OGG_PKTS_PER_PAGE", 10)
	m3u8Wait     = 20 * time.Second
)

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n > 0 {
			return time.Duration(n * float64(time.Second))
		}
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

// ---------- miloco API ----------

// milocoToken 每次连接前现读（miloco 重启会换 token）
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

func milocoWSURL(kind, did, token string) string {
	base := strings.Replace(milocoBase, "http", "ws", 1)
	return base + "/api/miot/ws/" + kind + "_stream" +
		"?camera_id=" + url.QueryEscape(did) +
		"&channel=" + url.QueryEscape(channel) +
		"&token=" + url.QueryEscape(token)
}

// ---------- G.711 解码（标准公式，源自 Sun g711.c） ----------

var alawTab, ulawTab [256]int16

func init() {
	for i := 0; i < 256; i++ {
		v := i ^ 0x55
		t := (v & 0x0F) << 4
		seg := (v & 0x70) >> 4
		if seg == 0 {
			t += 8
		} else if seg == 1 {
			t += 0x108
		} else {
			t += 0x108
			t <<= seg - 1
		}
		if v&0x80 != 0 {
			alawTab[i] = int16(-t)
		} else {
			alawTab[i] = int16(t)
		}

		u := ^uint8(i)
		t = int(u&0x0F)<<3 + 0x84
		t <<= int(u & 0x70 >> 4)
		if u&0x80 != 0 {
			ulawTab[i] = int16(0x84 - t)
		} else {
			ulawTab[i] = int16(t - 0x84)
		}
	}
}

func g711ToPCM(data []byte, alaw bool) []byte {
	tbl := &ulawTab
	if alaw {
		tbl = &alawTab
	}
	out := make([]byte, 0, len(data)*2)
	for _, b := range data {
		v := uint16(tbl[b])
		out = append(out, byte(v), byte(v>>8))
	}
	return out
}

// ---------- Ogg Opus 封装（音频直通 + 喂 ffmpeg 共用） ----------

// oggCRC Ogg CRC32：多项式 0x04c11db7，MSB-first，初值 0，无终值异或
var oggCRC [256]uint32

func init() {
	for i := 0; i < 256; i++ {
		r := uint32(i) << 24
		for j := 0; j < 8; j++ {
			if r&0x80000000 != 0 {
				r = (r << 1) ^ 0x04C11DB7
			} else {
				r <<= 1
			}
		}
		oggCRC[i] = r
	}
}

// oggPage 封装一页。packets 是若干完整包；lacing 用 <255 的段值标记包边界
// （整除 255 时补 0 终止段，与 Python 版一致）。包数超限返回 nil。
func oggPage(hdrType byte, granule uint64, serial, seq uint32, packets [][]byte) []byte {
	var segs []byte
	var payloadLen int
	for _, p := range packets {
		full, rem := len(p)/255, len(p)%255
		for i := 0; i < full; i++ {
			segs = append(segs, 255)
		}
		segs = append(segs, byte(rem))
		payloadLen += len(p)
	}
	if len(segs) == 0 || len(segs) > 255 {
		return nil
	}
	head := make([]byte, 27, 27+len(segs))
	copy(head, "OggS")
	head[4] = 0 // 流结构版本
	head[5] = hdrType
	binary.LittleEndian.PutUint64(head[6:], granule)
	binary.LittleEndian.PutUint32(head[14:], serial)
	binary.LittleEndian.PutUint32(head[18:], seq)
	// head[22:26] 为 CRC 占位（全零参与计算）
	head[26] = byte(len(segs))

	total := make([]byte, 0, 27+len(segs)+payloadLen)
	total = append(total, head...)
	total = append(total, segs...)
	for _, p := range packets {
		total = append(total, p...)
	}
	crc := uint32(0)
	for _, b := range total {
		crc = (crc<<8)&0xFFFFFF00 ^ oggCRC[(crc>>24)^uint32(b)&0xFF]
	}
	binary.LittleEndian.PutUint32(total[22:], crc)
	return total
}

func opusHeadPage(serial uint32) []byte {
	// OpusHead: 版本1, 单声道, preskip 0, 48kHz, 无增益, 单流映射
	head := []byte("OpusHead")
	head = append(head, 1, 1)
	head = append(head, 0, 0)             // preskip
	head = append(head, 0x80, 0xBB, 0, 0) // 48000 le32
	head = append(head, 0, 0)             // 输出增益
	head = append(head, 0)                // 单流映射
	return oggPage(0x02, 0, serial, 0, [][]byte{head})
}

func opusTagsPage(serial uint32) []byte {
	tags := []byte("OpusTags")
	tags = binary.LittleEndian.AppendUint32(tags, 5)
	tags = append(tags, "miloco"...)
	tags = binary.LittleEndian.AppendUint32(tags, 0)
	return oggPage(0x00, 0, serial, 1, [][]byte{tags})
}

// opusPktSamples 按 RFC6716 TOC 精确计算一个 opus 包的采样数（@48kHz）。
// 返回 0 表示非 Opus 或包异常。
func opusPktSamples(pkt []byte) int {
	if len(pkt) == 0 {
		return 0
	}
	cfg := pkt[0] >> 3
	code := pkt[0] & 3
	if cfg >= 32 {
		return 0
	}
	var n int
	switch code {
	case 0:
		n = 1
	case 1, 2:
		n = 2
	default: // code 3：帧数在第二字节低 6 位
		if len(pkt) < 2 {
			return 0
		}
		n = int(pkt[1] & 0x3F)
		if n == 0 {
			return 0
		}
	}
	var ms float64
	switch {
	case cfg < 12:
		ms = [...]float64{10, 20, 40, 60}[cfg%4]
	case cfg < 16:
		ms = [...]float64{10, 20}[cfg%2]
	default:
		ms = [...]float64{2.5, 5, 10, 20}[cfg%4]
	}
	return int(ms*48) * n
}

// OggMuxer 把裸 Opus 包连续装进 Ogg 页。granule 用首包实测采样数累计。
type OggMuxer struct {
	serial, seq   uint32
	granule       uint64
	samplesPerPkt int
	buf           [][]byte
	count         int
	PktTotal      int
}

func newOggMuxer() *OggMuxer {
	s := uint32(time.Now().UnixNano())
	if s == 0 {
		s = 1
	}
	return &OggMuxer{serial: s, seq: 2}
}

// start 返回 OpusHead/OpusTags 头两页
func (m *OggMuxer) start() []byte {
	return append(opusHeadPage(m.serial), opusTagsPage(m.serial)...)
}

// feed 喂一个 opus 包；攒够一页返回整页字节，否则返回 nil
func (m *OggMuxer) feed(pkt []byte, samples int) []byte {
	if m.samplesPerPkt == 0 {
		m.samplesPerPkt = samples
	}
	m.granule += uint64(samples)
	m.PktTotal++
	m.buf = append(m.buf, pkt)
	m.count++
	if m.count >= pktsPerPage {
		m.count = 0
		out := oggPage(0x00, m.granule, m.serial, m.seq, m.buf)
		m.seq++
		m.buf = m.buf[:0]
		return out
	}
	return nil
}

// flush 把残余包封成最后一页（EOS）
func (m *OggMuxer) flush() []byte {
	if len(m.buf) == 0 {
		return nil
	}
	out := oggPage(0x04, m.granule, m.serial, m.seq, m.buf)
	m.seq++
	m.buf = nil
	return out
}

// ---------- ffmpeg 流水线 ----------

type audioInfo struct {
	kind string // opus / g711a / g711u
	rate int
	ch   int
}

// lineWriter 把 ffmpeg stderr 逐行转成日志
type lineWriter struct {
	prefix string
	buf    []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		idx := bytes.IndexByte(w.buf, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimRight(string(w.buf[:idx]), "\r")
		if line != "" {
			logf("%s%s", w.prefix, line)
		}
		w.buf = w.buf[idx+1:]
	}
	if len(w.buf) > 4096 { // 防无换行输出堆积
		w.buf = w.buf[:0]
	}
	return len(p), nil
}

type ffmpegProc struct {
	cmd  *exec.Cmd
	vw   *os.File // 视频写端（av 模式）
	aw   *os.File // 音频写端（有音频时）
	done chan struct{}
}

// startFFmpeg 启动一次输出会话。组合：av（音视频 HLS）、aOnly（纯音频 HLS）
// 或两者同时（一次解码两路输出）。子进程管道从 fd 3 起编号。
func startFFmpeg(did string, audio *audioInfo, av, aOnly bool) (*ffmpegProc, error) {
	dir := filepath.Join(cacheDir, did)
	_ = os.MkdirAll(dir, 0o755)
	// 序列号每次重启从 0 开始，先清掉上一轮残留，避免孤儿片段堆积
	for _, pat := range []string{"s_*.ts", "a_*.ts"} {
		old, _ := filepath.Glob(filepath.Join(dir, pat))
		for _, f := range old {
			_ = os.Remove(f)
		}
	}
	for _, name := range []string{"index.m3u8", "a.m3u8"} {
		_ = os.Remove(filepath.Join(dir, name))
	}

	args := []string{"-hide_banner", "-loglevel", "error", "-nostats"}
	var maps []string
	var extraFiles []*os.File
	var vw, aw *os.File
	aIdx := 0

	if av {
		vr, vw2, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		extraFiles = append(extraFiles, vr) // 子进程 fd 3
		args = append(args,
			"-thread_queue_size", "512",
			"-fflags", "+genpts", "-use_wallclock_as_timestamps", "1",
			"-f", "h264", "-i", "pipe:3")
		maps = append(maps, "-map", "0:v:0")
		aIdx = 1
		vw = vw2
	}

	if audio != nil {
		ar, aw2, err := os.Pipe()
		if err != nil {
			if vw != nil {
				_ = vw.Close()
			}
			return nil, err
		}
		fdNo := 3 + len(extraFiles)
		extraFiles = append(extraFiles, ar)
		args = append(args, "-thread_queue_size", "512",
			"-use_wallclock_as_timestamps", "1")
		if audio.kind == "opus" {
			// 自产 Ogg 流喂给 ffmpeg（ffmpeg 自带 opus 解码）
			args = append(args, "-f", "ogg", "-i", fmt.Sprintf("pipe:%d", fdNo))
		} else {
			args = append(args, "-f", "s16le", "-ar", strconv.Itoa(audio.rate),
				"-ac", strconv.Itoa(audio.ch), "-i", fmt.Sprintf("pipe:%d", fdNo))
		}
		if av {
			maps = append(maps, "-map", fmt.Sprintf("%d:a:0", aIdx),
				"-c:a", "aac", "-b:a", "48k")
		}
		aw = aw2
	}

	if av {
		maps = append(maps, "-c:v", "copy",
			"-f", "hls", "-hls_time", "2", "-hls_list_size", "4",
			"-hls_flags", "delete_segments+temp_file+independent_segments",
			"-hls_segment_filename", filepath.Join(dir, "s_%09d.ts"),
			filepath.Join(dir, "index.m3u8"))
	}
	if aOnly && audio != nil {
		maps = append(maps,
			"-map", fmt.Sprintf("%d:a:0", aIdx), "-c:a", "aac", "-b:a", "48k",
			"-f", "hls", "-hls_time", "2", "-hls_list_size", "4",
			"-hls_flags", "delete_segments+temp_file+independent_segments",
			"-hls_segment_filename", filepath.Join(dir, "a_%09d.ts"),
			filepath.Join(dir, "a.m3u8"))
	}

	args = append(args, maps...)
	cmd := exec.Command(ffmpegBin, args...)
	cmd.ExtraFiles = extraFiles
	cmd.Stderr = &lineWriter{prefix: "[ffmpeg] "}

	if err := cmd.Start(); err != nil {
		return nil, err
	}
	// 父进程关掉读端，只保留写端
	for _, r := range extraFiles {
		_ = r.Close()
	}
	f := &ffmpegProc{cmd: cmd, vw: vw, aw: aw, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(f.done)
	}()
	mode := ""
	if av {
		mode += "av"
	}
	if aOnly && audio != nil {
		mode += "+audio"
	}
	logf("[%s] ffmpeg 已启动 (%s)", did, mode)
	return f, nil
}

func (f *ffmpegProc) alive() bool {
	select {
	case <-f.done:
		return false
	default:
		return true
	}
}

func (f *ffmpegProc) stop(did string) {
	// 先关写端让 ffmpeg 收到 EOF 正常收尾
	if f.vw != nil {
		_ = f.vw.Close()
	}
	if f.aw != nil {
		_ = f.aw.Close()
	}
	if f.alive() {
		_ = f.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-f.done:
		case <-time.After(3 * time.Second):
			_ = f.cmd.Process.Kill()
			<-f.done
		}
	}
	logf("[%s] ffmpeg 已退出", did)
}

// ---------- 摄像头流水线 ----------

// cameraPipeline 一台摄像头的拉流管理：视频/音频 goroutine + ffmpeg。
// av / audio 两个端点独立计时；输出组合变化时自动重建 ffmpeg。
type cameraPipeline struct {
	did string

	mu            sync.Mutex
	avAccess      time.Time
	aAccess       time.Time
	running       bool          // supervise goroutine 是否存活
	stopCh        chan struct{} // 整条流水线停止
	genStop       chan struct{} // 当前代际退出
	ff            *ffmpegProc
	videoWS       *websocket.Conn // 当前代际 WS（teardown 时关闭以打断阻塞读）
	audioWS       *websocket.Conn
	pipeReady     chan struct{} // 关闭即代表 ffmpeg 管道可写
	audioCh       chan audioInfo
	audioGot      *audioInfo
	videoOK       atomic.Bool // 已收到关键帧
	fails         int
	superviseDone chan struct{} // supervise 退出信号
}

func newCameraPipeline(did string) *cameraPipeline {
	return &cameraPipeline{did: did, superviseDone: make(chan struct{})}
}

func (p *cameraPipeline) touchAV() {
	p.mu.Lock()
	p.avAccess = time.Now()
	running := p.running
	p.mu.Unlock()
	if !running {
		p.start()
	}
}

func (p *cameraPipeline) touchAudio() {
	p.mu.Lock()
	p.aAccess = time.Now()
	running := p.running
	p.mu.Unlock()
	if !running {
		p.start()
	}
}

func (p *cameraPipeline) avActive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Since(p.avAccess) < idleTimeout
}

func (p *cameraPipeline) aActive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Since(p.aAccess) < idleTimeout
}

func (p *cameraPipeline) isRunning() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

func (p *cameraPipeline) ffAlive() bool {
	ff := p.currentFF()
	return ff != nil && ff.alive()
}

// start 拉起 supervise goroutine（幂等），并清掉上一场残留文件
func (p *cameraPipeline) start() {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return
	}
	p.running = true
	p.stopCh = make(chan struct{})
	p.mu.Unlock()

	// 立刻清掉上一场残留的 m3u8/分片，避免把旧播放列表吐给播放器
	dir := filepath.Join(cacheDir, p.did)
	for _, name := range []string{"index.m3u8", "a.m3u8"} {
		_ = os.Remove(filepath.Join(dir, name))
	}
	for _, pat := range []string{"s_*.ts", "a_*.ts"} {
		old, _ := filepath.Glob(filepath.Join(dir, pat))
		for _, f := range old {
			_ = os.Remove(f)
		}
	}
	logf("[%s] 开始拉流", p.did)
	go p.supervise()
}

// stop 停整条流水线（janitor 调用，幂等）
func (p *cameraPipeline) stop() {
	p.mu.Lock()
	stopCh := p.stopCh
	p.mu.Unlock()
	if stopCh != nil {
		select {
		case <-stopCh:
		default:
			close(stopCh)
		}
	}
	select {
	case <-p.superviseDone:
	case <-time.After(8 * time.Second):
	}
}

// supervise 重连监督循环：断线退避、组合变化重建、全空闲退出
func (p *cameraPipeline) supervise() {
	defer func() {
		p.teardown()
		p.mu.Lock()
		p.running = false
		p.stopCh = nil
		p.mu.Unlock()
		close(p.superviseDone)
	}()

	stopCh := p.stopCh
	for {
		avOn, aOn := p.avActive(), p.aActive()
		if !avOn && !aOn {
			logf("[%s] 无人观看，断流", p.did)
			return
		}
		cur := [2]bool{avOn, aOn}
		err := p.streamOnce(stopCh, avOn, aOn, cur)
		p.teardown()
		if err == nil {
			p.mu.Lock()
			p.fails = 0
			p.mu.Unlock()
		} else {
			p.mu.Lock()
			p.fails++
			logf("[%s] 流异常: %v", p.did, err)
			p.mu.Unlock()
		}
		select {
		case <-stopCh:
			return
		default:
		}
		wait := 3 * p.fails
		if wait < 1 {
			wait = 1
		}
		if wait > 15 {
			wait = 15
		}
		logf("[%s] %ds 后重连", p.did, wait)
		select {
		case <-stopCh:
			return
		case <-time.After(time.Duration(wait) * time.Second):
		}
	}
}

// teardown 结束当前代际：通知热路径 goroutine 退出并停 ffmpeg
func (p *cameraPipeline) teardown() {
	p.mu.Lock()
	gen := p.genStop
	p.genStop = nil
	ff := p.ff
	p.ff = nil
	p.pipeReady = nil
	p.audioCh = nil
	p.audioGot = nil
	p.mu.Unlock()
	p.videoOK.Store(false)
	if gen != nil {
		select {
		case <-gen:
		default:
			close(gen)
		}
	}
	// 关闭 WS 连接打断阻塞中的读（gorilla 允许并发 Close）
	if gen != nil {
		p.mu.Lock()
		vws, aws := p.videoWS, p.audioWS
		p.videoWS, p.audioWS = nil, nil
		p.mu.Unlock()
		if vws != nil {
			_ = vws.Close()
		}
		if aws != nil {
			_ = aws.Close()
		}
	}
	if ff != nil {
		ff.stop(p.did)
	}
}

// streamOnce 单代际拉流：起 WS goroutine → 探测音频 → 启 ffmpeg → 守望。
// 返回 nil 表示正常结束（组合变化/停流），非 nil 表示需要重连的异常。
func (p *cameraPipeline) streamOnce(stopCh chan struct{}, avOn, aOn bool, cur [2]bool) error {
	genStop := make(chan struct{})
	pipeReady := make(chan struct{})
	audioCh := make(chan audioInfo, 1)
	p.mu.Lock()
	p.genStop = genStop
	p.pipeReady = pipeReady
	p.audioCh = audioCh
	p.audioGot = nil
	p.mu.Unlock()
	p.videoOK.Store(false)

	token := milocoToken()
	var videoDone, audioDone chan struct{}
	if avOn {
		videoDone = make(chan struct{})
		go p.videoLoop(genStop, token, videoDone)
	}
	if aOn {
		audioDone = make(chan struct{})
		go p.audioLoop(genStop, token, audioDone)
		// 等音频编码探测（≤8s），决定 ffmpeg 音频输入参数
		select {
		case info := <-audioCh:
			p.mu.Lock()
			p.audioGot = &info
			p.mu.Unlock()
		case <-time.After(8 * time.Second):
		}
	}
	p.mu.Lock()
	audio := p.audioGot
	p.mu.Unlock()

	if !avOn && audio == nil {
		return fmt.Errorf("无音频可用，纯音频模式无法建立")
	}

	ff, err := startFFmpeg(p.did, audio, avOn, aOn)
	if err != nil {
		return fmt.Errorf("ffmpeg 启动失败: %w", err)
	}
	p.mu.Lock()
	p.ff = ff
	p.mu.Unlock()
	close(pipeReady) // 通知热路径 goroutine 可以写管道

	// 守望：ffmpeg 死 / WS goroutine 死 / 输出组合变化 → 退出本代际重建
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-stopCh:
			return nil
		case <-genStop:
			return nil
		case <-tick.C:
		}
		if !ff.alive() {
			return fmt.Errorf("ffmpeg 意外退出")
		}
		if avOn && isClosed(videoDone) {
			return fmt.Errorf("视频 WS 断开")
		}
		if aOn && audio != nil && isClosed(audioDone) {
			return fmt.Errorf("音频 WS 断开")
		}
		now := [2]bool{p.avActive(), p.aActive()}
		if now != cur {
			logf("[%s] 输出组合变化 %v → %v，重建", p.did, cur, now)
			return nil
		}
		if !now[0] && !now[1] {
			return nil
		}
	}
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// isZeroPad 校验 16B 帧头的零填充区
func isZeroPad(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// videoLoop 热路径：WS 收帧 → 校验 16B 头 → 等关键帧 → 剥头写 ffmpeg 管道
func (p *cameraPipeline) videoLoop(genStop chan struct{}, token string, done chan struct{}) {
	defer close(done)
	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	ws, _, err := dialer.Dial(milocoWSURL("video", p.did, token), nil)
	if err != nil {
		logf("[%s] 视频线程异常退出: %v", p.did, err)
		return
	}
	defer ws.Close()
	ws.SetReadLimit(1 << 22)
	p.mu.Lock()
	p.videoWS = ws // teardown 时关闭以打断阻塞读
	p.mu.Unlock()

	// gorilla 规矩：读一旦出错（含对端关闭）连接即坏，必须退出读循环；
	// 阻塞读靠 teardown 关闭连接打断，不做超时轮询
	for {
		_, msg, err := ws.ReadMessage()
		if err != nil {
			return
		}
		if len(msg) <= 16 {
			continue
		}
		if !isZeroPad(msg[1:9]) { // 16B 头: [0]=关键帧 [1:9]=零填充
			continue
		}
		if msg[0] == 1 {
			p.videoOK.Store(true)
		}
		ready := false
		select {
		case <-p.pipeReadyCh():
			ready = true
		default:
		}
		if !ready || !p.videoOK.Load() {
			continue // 丢等关键帧之前的帧（mid-GOP 接入本来也不能解）
		}
		ff := p.currentFF()
		if ff == nil || ff.vw == nil {
			return
		}
		if _, err := ff.vw.Write(msg[16:]); err != nil {
			return
		}
	}
}

// audioLoop 热路径：先收编码探测（JSON 文本帧），随后持续封装/解码喂管道
func (p *cameraPipeline) audioLoop(genStop chan struct{}, token string, done chan struct{}) {
	defer close(done)
	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second}
	ws, _, err := dialer.Dial(milocoWSURL("audio", p.did, token), nil)
	if err != nil {
		logf("[%s] 音频线程异常退出: %v", p.did, err)
		return
	}
	defer ws.Close()
	ws.SetReadLimit(1 << 22)
	p.mu.Lock()
	p.audioWS = ws // teardown 时关闭以打断阻塞读
	p.mu.Unlock()

	var kind string
	var mux *OggMuxer
	headerWritten := false
	warned := false

	// 同 videoLoop：读错即退出，阻塞读由 teardown 关闭连接打断
	for {
		msgType, msg, err := ws.ReadMessage()
		if err != nil {
			return
		}
		if msgType == websocket.TextMessage {
			var probe struct {
				Codec string `json:"codec"`
			}
			if json.Unmarshal(msg, &probe) != nil {
				continue
			}
			if probe.Codec == "opus" || probe.Codec == "g711a" || probe.Codec == "g711u" {
				kind = probe.Codec
				info := audioInfo{kind: kind, rate: 8000, ch: 1}
				if kind == "opus" {
					info.rate, info.ch = 48000, 1
					mux = newOggMuxer()
				}
				p.setAudio(info)
			}
			continue
		}
		if len(msg) == 0 {
			continue
		}
		if kind == "" { // 迟到者没等到 init，按帧长启发
			if len(msg) <= 220 {
				kind = "g711a"
			} else {
				kind = "opus"
			}
			info := audioInfo{kind: kind, rate: 8000, ch: 1}
			if kind == "opus" {
				info.rate, info.ch = 48000, 1
				mux = newOggMuxer()
			}
			p.setAudio(info)
		}

		ready := false
		select {
		case <-p.pipeReadyCh():
			ready = true
		default:
		}
		if !ready {
			continue
		}
		ff := p.currentFF()
		if ff == nil || ff.aw == nil {
			return
		}
		var werr error
		if kind == "opus" {
			samples := opusPktSamples(msg)
			if samples == 0 {
				continue
			}
			// 首包前先写 OpusHead/OpusTags 头两页，ffmpeg 靠它们识别 Ogg 流
			if !headerWritten {
				if _, werr = ff.aw.Write(mux.start()); werr != nil {
					logf("[%s] 音频泵停止: %v", p.did, werr)
					return
				}
				headerWritten = true
			}
			if page := mux.feed(msg, samples); page != nil {
				_, werr = ff.aw.Write(page)
			}
		} else {
			_, werr = ff.aw.Write(g711ToPCM(msg, kind == "g711a"))
		}
		if werr != nil {
			if !warned {
				warned = true
				logf("[%s] 音频泵停止: %v", p.did, werr)
			}
			return
		}
	}
}

func (p *cameraPipeline) setAudio(info audioInfo) {
	p.mu.Lock()
	p.audioGot = &info
	ch := p.audioCh
	p.mu.Unlock()
	if ch != nil {
		select {
		case ch <- info:
		default:
		}
	}
}

func (p *cameraPipeline) currentFF() *ffmpegProc {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ff
}

func (p *cameraPipeline) pipeReadyCh() chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pipeReady
}

// ---------- Web 服务 ----------

type cameraEntry struct {
	Did  string `json:"did"`
	Name string `json:"name"`
}

type bridge struct {
	mu      sync.Mutex
	pipes   map[string]*cameraPipeline
	cameras []cameraEntry
}

func (b *bridge) pipe(did string) *cameraPipeline {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.pipes[did]
	if !ok {
		p = newCameraPipeline(did)
		b.pipes[did] = p
	}
	return p
}

func (b *bridge) hasPipe(did string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.pipes[did]
	return ok
}

// janitor 每 5s 扫描：整条流水线活着但两端都超时 → 停流
func (b *bridge) janitor() {
	for {
		time.Sleep(5 * time.Second)
		b.mu.Lock()
		pipes := make([]*cameraPipeline, 0, len(b.pipes))
		for _, p := range b.pipes {
			pipes = append(pipes, p)
		}
		b.mu.Unlock()
		for _, p := range pipes {
			if p.isRunning() && !p.avActive() && !p.aActive() {
				p.stop()
			}
		}
	}
}

// refreshCameras 周期刷新摄像头列表（healthz 展示用）
func (b *bridge) refreshCameras() {
	client := &http.Client{Timeout: 10 * time.Second}
	for {
		var err error
		if token := milocoToken(); token == "" {
			err = fmt.Errorf("无法读取 miloco token")
		} else {
			err = func() error {
				req, _ := http.NewRequest("GET", milocoBase+"/api/miot/scope/cameras", nil)
				req.Header.Set("Authorization", "Bearer "+token)
				resp, err := client.Do(req)
				if err != nil {
					return err
				}
				defer resp.Body.Close()
				var body struct {
					Data []struct {
						Did  json.Number `json:"did"`
						Name string      `json:"name"`
					} `json:"data"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
					return err
				}
				list := make([]cameraEntry, 0, len(body.Data))
				for _, c := range body.Data {
					did := c.Did.String()
					name := c.Name
					if name == "" {
						name = did
					}
					list = append(list, cameraEntry{Did: did, Name: name})
				}
				b.mu.Lock()
				b.cameras = list
				b.mu.Unlock()
				return nil
			}()
		}
		if err != nil {
			logf("摄像头列表刷新失败: %v", err)
		}
		time.Sleep(300 * time.Second)
	}
}

func nocacheHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Access-Control-Allow-Origin", "*")
}

// hIndex 根路径只是个流服务，跳转到控制台页面
func (b *bridge) hIndex(w http.ResponseWriter, r *http.Request) {
	hostname := strings.Split(r.Host, ":")[0]
	http.Redirect(w, r, "http://"+hostname+":"+consolePort+"/", http.StatusFound)
}

func (b *bridge) serveM3u8(w http.ResponseWriter, r *http.Request, name string, touch func(*cameraPipeline)) {
	did := r.PathValue("did")
	p := b.pipe(did)
	touch(p)
	path := filepath.Join(cacheDir, did, name)
	deadline := time.Now().Add(m3u8Wait)
	for {
		if _, err := os.Stat(path); err == nil {
			break
		}
		if time.Now().After(deadline) || !p.isRunning() {
			w.Header().Set("Retry-After", "3")
			nocacheHeaders(w)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("流不可用（摄像头离线？）"))
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	// ffmpeg 已死但残留了 ENDLIST 播放列表时返回 503，
	// 否则 hls.js 会把它当「直播结束」一直空转
	if !p.ffAlive() {
		if data, err := os.ReadFile(path); err == nil && bytes.Contains(data, []byte("#EXT-X-ENDLIST")) {
			w.Header().Set("Retry-After", "5")
			nocacheHeaders(w)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("流重建中"))
			return
		}
	}
	nocacheHeaders(w)
	w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	http.ServeFile(w, r, path)
}

func (b *bridge) serveSeg(w http.ResponseWriter, r *http.Request, touch func(*cameraPipeline)) {
	did := r.PathValue("did")
	seg := r.PathValue("seg")
	// Go mux 通配不能带后缀，这里自己校验 .ts
	if !strings.HasSuffix(seg, ".ts") || strings.Contains(seg, "/") {
		nocacheHeaders(w)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("gone"))
		return
	}
	if b.hasPipe(did) {
		touch(b.pipe(did))
	}
	path := filepath.Join(cacheDir, did, strings.TrimSuffix(seg, ".ts")+".ts")
	if _, err := os.Stat(path); err != nil {
		nocacheHeaders(w)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("gone"))
		return
	}
	nocacheHeaders(w)
	w.Header().Set("Content-Type", "video/mp2t")
	http.ServeFile(w, r, path)
}

func (b *bridge) hCamM3u8(w http.ResponseWriter, r *http.Request) {
	b.serveM3u8(w, r, "index.m3u8", (*cameraPipeline).touchAV)
}

func (b *bridge) hAudioM3u8(w http.ResponseWriter, r *http.Request) {
	b.serveM3u8(w, r, "a.m3u8", (*cameraPipeline).touchAudio)
}

func (b *bridge) hCamSeg(w http.ResponseWriter, r *http.Request) {
	b.serveSeg(w, r, (*cameraPipeline).touchAV)
}

func (b *bridge) hAudioSeg(w http.ResponseWriter, r *http.Request) {
	b.serveSeg(w, r, (*cameraPipeline).touchAudio)
}

func (b *bridge) hHealth(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	n := len(b.cameras)
	b.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(fmt.Sprintf(`{"ok":true,"cameras":%d}`, n)))
}

// hAudioOgg Ogg Opus 直通流（供 ffmpeg/STT 等程序低开销消费）。
// 生产者 goroutine 收包→攒页，每页才投递一次（写 syscall 同步减少）。
func (b *bridge) hAudioOgg(w http.ResponseWriter, r *http.Request) {
	did := r.PathValue("did")
	nocacheHeaders(w)
	w.Header().Set("Content-Type", "application/ogg")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	pages := make(chan []byte, 64)
	put := func(page []byte) {
		if page == nil {
			return
		}
		select {
		case pages <- page:
		default:
			// 满时丢最旧，保证平滑及时消费
			select {
			case <-pages:
			default:
			}
			select {
			case pages <- page:
			default:
			}
		}
	}
	mux := newOggMuxer()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go b.oggProducer(ctx, did, mux, put)

	timeout := time.NewTimer(60 * time.Second)
	defer timeout.Stop()
clientLoop:
	for {
		select {
		case page := <-pages:
			if page == nil { // 生产者退出哨兵
				break clientLoop
			}
			if _, err := w.Write(page); err != nil {
				break clientLoop
			}
			if flusher != nil {
				flusher.Flush()
			}
			if !timeout.Stop() {
				<-timeout.C
			}
			timeout.Reset(60 * time.Second)
		case <-timeout.C:
			break clientLoop
		case <-r.Context().Done():
			break clientLoop
		}
	}
	cancel()
	logf("[%s] ogg 直通流客户端断开 (packets=%d, granule=%.1fs)",
		did, mux.PktTotal, float64(mux.granule)/48000)
}

// oggProducer 收包→攒页（含 Ogg 封装/CRC），非 Opus 流则退出
func (b *bridge) oggProducer(ctx context.Context, did string, mux *OggMuxer, put func([]byte)) {
	defer func() {
		if page := mux.flush(); page != nil {
			put(page)
		}
		put(nil) // 结束哨兵
	}()
	token := milocoToken()
	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second}
	ws, _, err := dialer.Dial(milocoWSURL("audio", did, token), nil)
	if err != nil {
		logf("[%s] ogg 生产者退出: %v", did, err)
		return
	}
	defer ws.Close()
	ws.SetReadLimit(1 << 22)
	// 客户端断开（ctx 取消）时关闭连接，打断阻塞读
	go func() {
		<-ctx.Done()
		_ = ws.Close()
	}()

	put(mux.start()) // OpusHead/OpusTags 头两页
	for {
		msgType, msg, err := ws.ReadMessage()
		if err != nil {
			return
		}
		if msgType != websocket.BinaryMessage || len(msg) == 0 {
			continue
		}
		samples := opusPktSamples(msg)
		if samples == 0 {
			logf("[%s] 音频非 Opus 或包异常，ogg 直通退出", did)
			return
		}
		if page := mux.feed(msg, samples); page != nil {
			put(page)
		}
	}
}

// ---------- main ----------

func main() {
	_ = os.MkdirAll(cacheDir, 0o755)
	b := &bridge{pipes: map[string]*cameraPipeline{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", b.hIndex)
	mux.HandleFunc("GET /cam/{did}/index.m3u8", b.hCamM3u8)
	mux.HandleFunc("GET /cam/{did}/{seg}", b.hCamSeg)
	mux.HandleFunc("GET /audio/{did}/index.m3u8", b.hAudioM3u8)
	mux.HandleFunc("GET /audio/{did}/{seg}", b.hAudioSeg)
	mux.HandleFunc("GET /audio/{did}/stream.ogg", b.hAudioOgg)
	mux.HandleFunc("GET /healthz", b.hHealth)

	go b.janitor()
	go b.refreshCameras()

	addr := listenHost + ":" + listenPort
	logf("桥接服务已启动: http://%s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		logf("HTTP 服务退出: %v", err)
		os.Exit(1)
	}
}
