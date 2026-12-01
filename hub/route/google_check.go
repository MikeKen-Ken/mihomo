package route

import (
	"context"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
)

const (
	youtubePremiumProbeURL   = "https://www.youtube.com/premium"
	defaultGoogleCheckMillis = 8000
	minGoogleCheckMillis     = 1500
	maxGoogleCheckMillis     = 20000
	maxGoogleCheckBodyBytes  = 2 * 1024 * 1024
)

var (
	innertubeGLRegex = regexp.MustCompile(`"INNERTUBE_CONTEXT_GL"\s*:\s*"([A-Z]{2})"`)
	genericGLRegex   = regexp.MustCompile(`"GL"\s*:\s*"([A-Z]{2})"`)

	unsupportedGoogleRegions = map[string]bool{
		"CN": true,
		"HK": true,
		"MO": true,
		"RU": true,
		"BY": true,
		"IR": true,
		"KP": true,
		"SY": true,
		"CU": true,
		"VE": true,
		"AF": true,
	}
)

type googleCheckResult struct {
	Status     string `json:"status"` // "ok" | "cn_blocked" | "geo_blocked" | "inconclusive" | "unreachable"
	Supported  bool   `json:"supported"`
	Region     string `json:"region,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Error      string `json:"error,omitempty"`
	HTTPStatus int    `json:"httpStatus,omitempty"`
	LatencyMs  int64  `json:"latencyMs"`
}

func extractYouTubeGL(body string) string {
	if match := innertubeGLRegex.FindStringSubmatch(body); len(match) == 2 {
		return match[1]
	}
	if match := genericGLRegex.FindStringSubmatch(body); len(match) == 2 {
		return match[1]
	}
	return ""
}

func classifyYouTubePremiumResponse(statusCode int, body string) googleCheckResult {
	gl := extractYouTubeGL(body)
	lowerBody := strings.ToLower(body)

	if strings.Contains(body, "YouTube Premium is not available in your country") ||
		strings.Contains(lowerBody, "is not available in your country") {
		region := "CN"
		if gl != "" && unsupportedGoogleRegions[gl] {
			region = gl
		}
		return googleCheckResult{
			Status:     "cn_blocked",
			Supported:  false,
			Region:     region,
			Reason:     "YouTube Premium is not available in your country",
			HTTPStatus: statusCode,
		}
	}

	if gl != "" && unsupportedGoogleRegions[gl] {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     gl,
			Reason:     fmt.Sprintf("Google region %s is not supported", gl),
			HTTPStatus: statusCode,
		}
	}

	if statusCode == http.StatusOK && gl != "" &&
		(strings.Contains(body, "ytInitialData") ||
			strings.Contains(body, "YouTube Premium") ||
			strings.Contains(body, "Get YouTube Premium") ||
			strings.Contains(body, "Try it free")) {
		return googleCheckResult{
			Status:     "ok",
			Supported:  true,
			Region:     gl,
			HTTPStatus: statusCode,
		}
	}

	return googleCheckResult{
		Status:     "inconclusive",
		Supported:  false,
		Region:     gl,
		Reason:     fmt.Sprintf("inconclusive response (HTTP %d)", statusCode),
		HTTPStatus: statusCode,
	}
}

func parseGoogleCheckTimeout(raw string) time.Duration {
	ms := defaultGoogleCheckMillis
	if raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			ms = parsed
		}
	}
	if ms < minGoogleCheckMillis {
		ms = minGoogleCheckMillis
	} else if ms > maxGoogleCheckMillis {
		ms = maxGoogleCheckMillis
	}
	return time.Duration(ms) * time.Millisecond
}

func getProxyGoogleCheck(w http.ResponseWriter, r *http.Request) {
	timeout := parseGoogleCheckTimeout(r.URL.Query().Get("timeout"))
	proxy := r.Context().Value(CtxKeyProxy).(C.Proxy)

	start := time.Now()
	baseCtx := C.WithSuppressGroupOutboundFailureStats(r.Context())
	ctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		render.JSON(w, r, googleCheckResult{
			Status:    "unreachable",
			Supported: false,
			Error:     err.Error(),
			LatencyMs: time.Since(start).Milliseconds(),
		})
		return
	}

	transport := &http.Transport{
		DialContext: func(dialCtx context.Context, _ string, addr string) (net.Conn, error) {
			var meta C.Metadata
			if err := meta.SetRemoteAddress(addr); err != nil {
				return nil, err
			}
			return proxy.DialContext(dialCtx, &meta)
		},
		TLSHandshakeTimeout: timeout,
		TLSClientConfig:     tlsConfig,
		DisableKeepAlives:   true,
	}
	client := http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("stopped after 5 redirects")
			}
			req.Header.Set("Accept-Language", "en-US,en;q=0.9")
			req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
			if strings.HasSuffix(req.URL.Hostname(), "youtube.com") {
				req.Header.Set("Cookie", "CONSENT=YES+cb.20210328-17-p0.en+FX+999")
			}
			return nil
		},
	}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, youtubePremiumProbeURL, nil)
	if err != nil {
		render.JSON(w, r, googleCheckResult{
			Status:    "unreachable",
			Supported: false,
			Error:     err.Error(),
			LatencyMs: time.Since(start).Milliseconds(),
		})
		return
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Cookie", "CONSENT=YES+cb.20210328-17-p0.en+FX+999")

	resp, err := client.Do(req)
	if err != nil {
		render.JSON(w, r, googleCheckResult{
			Status:    "unreachable",
			Supported: false,
			Error:     err.Error(),
			LatencyMs: time.Since(start).Milliseconds(),
		})
		return
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxGoogleCheckBodyBytes))
	if err != nil {
		render.JSON(w, r, googleCheckResult{
			Status:     "unreachable",
			Supported:  false,
			Error:      err.Error(),
			HTTPStatus: resp.StatusCode,
			LatencyMs:  time.Since(start).Milliseconds(),
		})
		return
	}

	res := classifyYouTubePremiumResponse(resp.StatusCode, string(bodyBytes))
	res.LatencyMs = time.Since(start).Milliseconds()
	render.JSON(w, r, res)
}
