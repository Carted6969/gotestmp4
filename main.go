package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const ua = "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Mobile Safari/537.36"

var (
	ytRe          = regexp.MustCompile(`(?:youtube\.com/(?:watch\?(?:.*&)?v=|shorts/|embed/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})`)
	idRe          = regexp.MustCompile(`^[a-zA-Z0-9_-]{11}$`)
	unsafeTitleRe = regexp.MustCompile(`[#?&|/<>:"\\*]+`)
	spaceRe       = regexp.MustCompile(`\s+`)
	safeNameRe    = regexp.MustCompile(`[^a-zA-Z0-9._\- ()]+`)

	retryStatuses = map[int]bool{
		502: true, 503: true, 504: true, 520: true, 522: true, 524: true,
	}

	apiTransport = &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 4 * time.Second,
		ForceAttemptHTTP2:   true,
	}

	dlTransport = &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   4 * time.Second,
		ResponseHeaderTimeout: 25 * time.Second,
		DisableCompression:    true,
	}

	// Jar is nil by default -> completely stateless (no cookies stored or sent)
	apiClient = &http.Client{Transport: apiTransport}
	dlClient  = &http.Client{
		Transport: dlTransport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	bufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 131072) // 128 KB stream buffer
			return &b
		},
	}

	metaCache   = newTTLCache[string](512, 6*time.Hour)
	resultCache = newTTLCache[map[string]any](256, 15*time.Minute)
)

type cacheEntry[V any] struct {
	val V
	exp time.Time
}

type ttlCache[V any] struct {
	mu      sync.Mutex
	data    map[string]cacheEntry[V]
	maxsize int
	ttl     time.Duration
}

func newTTLCache[V any](maxsize int, ttl time.Duration) *ttlCache[V] {
	return &ttlCache[V]{
		data:    make(map[string]cacheEntry[V], maxsize),
		maxsize: maxsize,
		ttl:     ttl,
	}
}

func (c *ttlCache[V]) Get(key string) (V, bool) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.data[key]
	if !ok {
		var zero V
		return zero, false
	}
	if !now.Before(e.exp) {
		delete(c.data, key)
		var zero V
		return zero, false
	}
	return e.val, true
}

func (c *ttlCache[V]) Set(key string, val V) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.data[key]; !exists && len(c.data) >= c.maxsize {
		var oldestKey string
		var oldestExp time.Time
		first := true
		for k, v := range c.data {
			if !now.Before(v.exp) {
				delete(c.data, k)
				continue
			}
			if first || v.exp.Before(oldestExp) {
				oldestKey, oldestExp, first = k, v.exp, false
			}
		}
		if len(c.data) >= c.maxsize && !first {
			delete(c.data, oldestKey)
		}
	}
	c.data[key] = cacheEntry[V]{val: val, exp: now.Add(c.ttl)}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func cloneMap(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src)+1)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func requestBaseURL(r *http.Request) string {
	proto := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0])
	if proto == "" {
		if r.TLS != nil {
			proto = "https"
		} else {
			proto = "http"
		}
	}
	host := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Host"), ",")[0])
	if host == "" {
		host = r.Host
	}
	return proto + "://" + strings.TrimRight(host, "/")
}

func parseTarget(raw string) (ytID, targetURL string, isYT bool) {
	raw = strings.TrimSpace(raw)
	if m := ytRe.FindStringSubmatch(raw); len(m) == 2 {
		return m[1], "https://www.youtube.com/watch?v=" + m[1], true
	}
	if idRe.MatchString(raw) {
		return raw, "https://www.youtube.com/watch?v=" + raw, true
	}
	return "", raw, false
}

func fallbackTitle(targetURL, ytID string) string {
	if ytID != "" {
		return ytID
	}
	host := "video"
	if u, err := url.Parse(targetURL); err == nil && u.Hostname() != "" {
		h := strings.TrimPrefix(u.Hostname(), "www.")
		if part, _, ok := strings.Cut(h, "."); ok && part != "" {
			host = part
		} else if h != "" {
			host = h
		}
	}
	return fmt.Sprintf("%s_%d", host, time.Now().Unix())
}

func sanitizeTitleForCnv(title, fallback string) string {
	cleaned := strings.TrimSpace(spaceRe.ReplaceAllString(unsafeTitleRe.ReplaceAllString(title, " "), " "))
	runes := []rune(cleaned)
	if len(runes) > 100 {
		cleaned = string(runes[:100])
	}
	if cleaned == "" {
		return fallback
	}
	return cleaned
}

func percentEncodeKeepSlash(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s) + 16)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || c == '/' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&0x0F])
		}
	}
	return b.String()
}

func sanitizeMinecnvURL(target string) string {
	prefix, rawFile, ok := strings.Cut(target, "file=")
	if !ok {
		return target
	}
	unescaped, err := url.PathUnescape(rawFile)
	if err != nil {
		unescaped = rawFile
	}
	return prefix + "file=" + percentEncodeKeepSlash(unescaped)
}

func makeProxyURL(base, serverPath string) string {
	return base + "/proxy?target=" + url.QueryEscape(sanitizeMinecnvURL(serverPath))
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case string:
		i, err := strconv.Atoi(strings.TrimSpace(n))
		return i, err == nil
	default:
		return 0, false
	}
}

func postCnv(ctx context.Context, endpoint string, payload any, timeout time.Duration, retries int) (map[string]any, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	endpointURL := "https://cnvmp3.com/" + endpoint
	var lastErr error

	for attempt := 0; attempt <= retries; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, timeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpointURL, bytes.NewReader(bodyBytes))
		if err != nil {
			cancel()
			return nil, err
		}
		req.Header.Set("User-Agent", ua)
		req.Header.Set("Accept", "*/*")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "https://cnvmp3.com")
		req.Header.Set("Referer", "https://cnvmp3.com/v55")

		resp, err := apiClient.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			if attempt < retries && ctx.Err() == nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, lastErr
		}

		if retryStatuses[resp.StatusCode] && attempt < retries {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			cancel()
			lastErr = fmt.Errorf("upstream status %d", resp.StatusCode)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		cancel()

		if readErr != nil {
			lastErr = readErr
			if attempt < retries && ctx.Err() == nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, lastErr
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			lastErr = fmt.Errorf("HTTP %d from %s", resp.StatusCode, endpoint)
			if attempt < retries && ctx.Err() == nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, lastErr
		}

		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, fmt.Errorf("invalid JSON from %s: %w", endpoint, err)
		}
		return out, nil
	}
	return nil, lastErr
}

func isDownloadValid(ctx context.Context, serverPath string) bool {
	u := sanitizeMinecnvURL(serverPath)
	reqCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", "https://cnvmp3.com/")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", "bytes=0-15")

	resp, err := dlClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return false
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "text/") || strings.HasPrefix(ct, "application/json") {
		return false
	}

	if resp.StatusCode == http.StatusPartialContent {
		_, _ = io.CopyN(io.Discard, resp.Body, 32) // Drain so keep-alive socket returns to pool
		if cr := resp.Header.Get("Content-Range"); strings.Contains(cr, "/") {
			totalStr := strings.TrimSpace(cr[strings.LastIndex(cr, "/")+1:])
			if total, err := strconv.Atoi(totalStr); err == nil && total < 1024 {
				return false
			}
		}
	} else if cl := resp.Header.Get("Content-Length"); cl != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(cl)); err == nil && n < 1024 {
			return false
		}
	}
	return true
}

func checkCacheEntry(ctx context.Context, ytID string, formatValue, quality int) map[string]any {
	cached, err := postCnv(ctx, "check_database.php", map[string]any{
		"youtube_id":  ytID,
		"quality":     quality,
		"formatValue": formatValue,
	}, 5*time.Second, 0)
	if err != nil {
		return nil
	}
	if ok, _ := cached["success"].(bool); !ok {
		return nil
	}
	data, _ := cached["data"].(map[string]any)
	if data == nil {
		return nil
	}
	if sp, _ := data["server_path"].(string); sp != "" && isDownloadValid(ctx, sp) {
		return data
	}
	return nil
}

func fetchYTTitle(ctx context.Context, targetURL, ytID, fallback string) string {
	if cached, ok := metaCache.Get(ytID); ok {
		return cached
	}
	meta, err := postCnv(ctx, "get_video_data.php", map[string]any{
		"url":   targetURL,
		"token": "1234",
	}, 15*time.Second, 1)
	if err == nil {
		if ok, _ := meta["success"].(bool); ok {
			if title, _ := meta["title"].(string); title != "" {
				metaCache.Set(ytID, title)
				return title
			}
		}
	}
	return fallback
}

func saveToCnvDB(ytID, serverPath string, quality int, title string, formatValue int) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	_, _ = postCnv(ctx, "insert_to_database.php", map[string]any{
		"youtube_id":  ytID,
		"server_path": serverPath,
		"quality":     quality,
		"title":       title,
		"formatValue": formatValue,
	}, 4*time.Second, 0)
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func proxyHandler(w http.ResponseWriter, r *http.Request) {
	target := r.URL.Query().Get("target")
	if target == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "Missing target"})
		return
	}

	safeTarget := sanitizeMinecnvURL(target)
	parsed, err := url.Parse(safeTarget)
	if err != nil {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "Invalid host"})
		return
	}
	host := strings.ToLower(parsed.Hostname())
	if (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		!(host == "minecnv.com" || strings.HasSuffix(host, ".minecnv.com")) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "Invalid host"})
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, safeTarget, nil)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", "https://cnvmp3.com/")
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := dlClient.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error":    "Upstream rejected download",
			"status":   resp.StatusCode,
			"location": resp.Header.Get("Location"),
		})
		return
	}

	ct := resp.Header.Get("Content-Type")
	ctLow := strings.ToLower(ct)
	cl := strings.TrimSpace(resp.Header.Get("Content-Length"))
	tooSmall := false
	if cl != "" {
		if n, err := strconv.Atoi(cl); err == nil && n < 1024 {
			tooSmall = true
		}
	}
	if strings.HasPrefix(ctLow, "text/") || strings.HasPrefix(ctLow, "application/json") || tooSmall {
		preview, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error":         "Upstream returned an expired or invalid file",
			"content_type":  ctLow,
			"upstream_body": string(preview),
		})
		return
	}

	rawName := "download.mp4"
	if _, after, ok := strings.Cut(target, "file="); ok {
		if unesc, err := url.PathUnescape(after); err == nil {
			after = unesc
		}
		rawName = strings.TrimLeft(after, "/")
	}
	safeName := strings.TrimSpace(safeNameRe.ReplaceAllString(rawName, "_"))
	if safeName == "" {
		safeName = "download.mp4"
	}

	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, safeName))
	w.Header().Set("Cache-Control", "private, max-age=1800")
	if cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	w.WriteHeader(http.StatusOK)

	bufPtr := bufPool.Get().(*[]byte)
	defer bufPool.Put(bufPtr)
	_, _ = io.CopyBuffer(w, resp.Body, *bufPtr)
}

func downloadHandler(w http.ResponseWriter, r *http.Request) {
	qParams := r.URL.Query()
	rawURL := qParams.Get("url")
	if rawURL == "" {
		rawURL = qParams.Get("youtube_id")
	}
	if rawURL == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "Missing url"})
		return
	}

	base := requestBaseURL(r)
	ytID, targetURL, isYT := parseTarget(rawURL)
	fmtParam := strings.ToLower(strings.TrimSpace(qParams.Get("format")))
	formatValue := 0
	qualities := []int{1080, 720}
	if fmtParam == "mp3" {
		formatValue = 1
		qualities = []int{0, 320, 128}
	}

	cacheKey := fmt.Sprintf("%s:%d", ytID, formatValue)
	currentStep := "init"

	// 1. Fast in-memory hit for recently verified conversions
	if isYT {
		if memHit, ok := resultCache.Get(cacheKey); ok {
			data := cloneMap(memHit)
			if sp, _ := data["server_path"].(string); sp != "" {
				data["proxy_url"] = makeProxyURL(base, sp)
			}
			w.Header().Set("Cache-Control", "public, s-maxage=300, stale-while-revalidate=600")
			writeJSON(w, http.StatusOK, map[string]any{"success": true, "cached": true, "data": data})
			return
		}
	}

	fbTitle := fallbackTitle(targetURL, ytID)
	var titleCh chan string

	// 2. Check all qualities in CnvMP3 DB concurrently while pre-fetching title
	if isYT {
		currentStep = "check_database.php"
		if _, ok := metaCache.Get(ytID); !ok {
			titleCh = make(chan string, 1)
			go func() {
				titleCh <- fetchYTTitle(r.Context(), targetURL, ytID, fbTitle)
			}()
		}

		cacheCtx, cancelCache := context.WithCancel(r.Context())
		chs := make([]chan map[string]any, len(qualities))
		for i, q := range qualities {
			ch := make(chan map[string]any, 1)
			chs[i] = ch
			go func(qual int, out chan<- map[string]any) {
				out <- checkCacheEntry(cacheCtx, ytID, formatValue, qual)
			}(q, ch)
		}

		// Preserve quality priority (1080 -> 720 / 0 -> 320 -> 128) and cancel lower checks on hit
		for _, ch := range chs {
			if hit := <-ch; hit != nil {
				cancelCache()
				resultCache.Set(cacheKey, cloneMap(hit))
				data := cloneMap(hit)
				if sp, _ := data["server_path"].(string); sp != "" {
					data["proxy_url"] = makeProxyURL(base, sp)
				}
				w.Header().Set("Cache-Control", "public, s-maxage=300, stale-while-revalidate=600")
				writeJSON(w, http.StatusOK, map[string]any{"success": true, "cached": true, "data": data})
				return
			}
		}
		cancelCache()
	}

	// 3. Resolve title (already fetched in parallel for YouTube)
	title := fbTitle
	if isYT {
		if cached, ok := metaCache.Get(ytID); ok {
			title = cached
		} else if titleCh != nil {
			title = <-titleCh
		}
	}
	cnvTitle := sanitizeTitleForCnv(title, fbTitle)

	// 4. Convert video
	currentStep = "download_video_ucep.php"
	var dlLink string
	usedQ := qualities[0]
	var lastRes map[string]any

	for _, q := range qualities {
		res, err := postCnv(r.Context(), "download_video_ucep.php", map[string]any{
			"url":         targetURL,
			"quality":     q,
			"title":       cnvTitle,
			"formatValue": formatValue,
		}, 60*time.Second, 2)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"success": false,
				"step":    currentStep,
				"error":   err.Error(),
			})
			return
		}
		lastRes = res
		if ok, _ := res["success"].(bool); ok {
			if link, _ := res["download_link"].(string); link != "" {
				dlLink = link
				usedQ = q
				break
			}
		}
		if et, ok := asInt(res["errorType"]); ok && et == 4 {
			break
		}
	}

	if dlLink == "" {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"success": false,
			"step":    currentStep,
			"error":   "Conversion failed",
			"details": lastRes,
		})
		return
	}

	resultData := map[string]any{
		"title":       title,
		"server_path": dlLink,
		"quality":     strconv.Itoa(usedQ),
		"youtube_id":  ytID,
	}
	if !isYT {
		resultData["youtube_id"] = nil
	}

	if isYT {
		resultCache.Set(cacheKey, cloneMap(resultData))
		go saveToCnvDB(ytID, dlLink, usedQ, cnvTitle, formatValue)
	}

	outData := cloneMap(resultData)
	outData["proxy_url"] = makeProxyURL(base, dlLink)

	w.Header().Set("Cache-Control", "public, s-maxage=300, stale-while-revalidate=600")
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"cached":  false,
		"data":    outData,
	})
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Not found"})
			return
		}
		healthHandler(w, r)
	})
	mux.HandleFunc("/proxy", proxyHandler)
	mux.HandleFunc("/download", downloadHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
