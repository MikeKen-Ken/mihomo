package route

import (
	"context"
	stdhttp "net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
)

func TestClassifyGeminiResponse(t *testing.T) {
	tests := []struct {
		name          string
		statusCode    int
		finalURL      string
		body          string
		wantStatus    string
		wantSupported bool
		wantRegion    string
	}{
		{
			name:          "ok with JPN and escaped 45631641 true",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `["test",2,1,200,"JPN",null],"\"45631641\":true"`,
			wantStatus:    "ok",
			wantSupported: true,
			wantRegion:    "JP",
		},
		{
			name:          "ok with USA and legacy 45631641,null,true",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"USA"][45631641,null,true]`,
			wantStatus:    "ok",
			wantSupported: true,
			wantRegion:    "US",
		},
		{
			name:          "ok with SGP and no flag",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/app",
			body:          `[null,2,1,200,"SGP"]`,
			wantStatus:    "ok",
			wantSupported: true,
			wantRegion:    "SG",
		},
		{
			name:          "cn_blocked with CHN",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"CHN"]`,
			wantStatus:    "cn_blocked",
			wantSupported: false,
			wantRegion:    "CN",
		},
		{
			name:          "cn_blocked when www.google.cn appears even with USA",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"USA"]<a href="https://www.google.cn/">CN</a>`,
			wantStatus:    "cn_blocked",
			wantSupported: false,
			wantRegion:    "CN",
		},
		{
			name:          "geo_blocked HKG",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"HKG"]`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "HK",
		},
		{
			name:          "geo_blocked RUS",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"RUS"]`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "RU",
		},
		{
			name:          "geo_blocked MAC",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"MAC"]`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "MO",
		},
		{
			name:          "geo_blocked VEN",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"VEN"]`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "VE",
		},
		{
			name:          "geo_blocked when 45631641 is false even if region is JPN",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `[null,2,1,200,"JPN"]\"45631641\":false`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "JP",
		},
		{
			name:          "geo_blocked on HTTP 403",
			statusCode:    http.StatusForbidden,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `<html>Forbidden</html>`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "",
		},
		{
			name:          "geo_blocked when redirected to /unavailable",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/unavailable",
			body:          `<html>Not available</html>`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "",
		},
		{
			name:          "inconclusive on consent redirect",
			statusCode:    http.StatusOK,
			finalURL:      "https://consent.google.com/m?continue=https://gemini.google.com/",
			body:          `<html>Before you continue</html>`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
		{
			name:          "inconclusive on sorry captcha path",
			statusCode:    http.StatusOK,
			finalURL:      "https://www.google.com/sorry/index",
			body:          `<html>Our systems have detected unusual traffic from your computer network.</html>`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
		{
			name:          "inconclusive on HTTP 429",
			statusCode:    http.StatusTooManyRequests,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `<html>Too Many Requests</html>`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
		{
			name:          "inconclusive on unknown html",
			statusCode:    http.StatusOK,
			finalURL:      "https://gemini.google.com/?hl=en",
			body:          `<html><body>Empty shell</body></html>`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyGeminiResponse(tc.statusCode, tc.finalURL, tc.body)
			if got.Status != tc.wantStatus {
				t.Fatalf("Status = %q, want %q (reason=%q)", got.Status, tc.wantStatus, got.Reason)
			}
			if got.Supported != tc.wantSupported {
				t.Fatalf("Supported = %v, want %v", got.Supported, tc.wantSupported)
			}
			if got.Region != tc.wantRegion {
				t.Fatalf("Region = %q, want %q", got.Region, tc.wantRegion)
			}
			if got.Probe != "gemini" {
				t.Fatalf("Probe = %q, want %q", got.Probe, "gemini")
			}
		})
	}
}

func TestClassifyGooglePlayResponse(t *testing.T) {
	tests := []struct {
		name          string
		statusCode    int
		finalURL      string
		body          string
		wantStatus    string
		wantSupported bool
		wantRegion    string
	}{
		{
			name:          "ok with JP",
			statusCode:    http.StatusOK,
			finalURL:      "https://play.google.com/store/games",
			body:          `{"zQmIje":"JP"}`,
			wantStatus:    "ok",
			wantSupported: true,
			wantRegion:    "JP",
		},
		{
			name:          "cn_blocked with CN",
			statusCode:    http.StatusOK,
			finalURL:      "https://play.google.com/store/games",
			body:          `{"zQmIje":"CN"}`,
			wantStatus:    "cn_blocked",
			wantSupported: false,
			wantRegion:    "CN",
		},
		{
			name:          "geo_blocked with HK",
			statusCode:    http.StatusOK,
			finalURL:      "https://play.google.com/store/games",
			body:          `{"zQmIje":"HK"}`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "HK",
		},
		{
			name:          "inconclusive without marker",
			statusCode:    http.StatusOK,
			finalURL:      "https://play.google.com/store/games",
			body:          `<html>Google Play</html>`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
		{
			name:          "inconclusive on consent redirect",
			statusCode:    http.StatusOK,
			finalURL:      "https://consent.google.com/m",
			body:          `{"zQmIje":"JP"}`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyGooglePlayResponse(tc.statusCode, tc.finalURL, tc.body)
			if got.Status != tc.wantStatus {
				t.Fatalf("Status = %q, want %q", got.Status, tc.wantStatus)
			}
			if got.Supported != tc.wantSupported {
				t.Fatalf("Supported = %v, want %v", got.Supported, tc.wantSupported)
			}
			if got.Region != tc.wantRegion {
				t.Fatalf("Region = %q, want %q", got.Region, tc.wantRegion)
			}
			if got.Probe != "play" {
				t.Fatalf("Probe = %q, want %q", got.Probe, "play")
			}
		})
	}
}

func TestClassifyYouTubeCrossCheck(t *testing.T) {
	t.Run("www.google.cn downgrades to cn_blocked", func(t *testing.T) {
		res, blocked := classifyYouTubeCrossCheck(http.StatusOK, "https://www.youtube.com/premium", `<a href="https://www.google.cn">CN</a>`)
		if !blocked || res.Status != "cn_blocked" || res.Region != "CN" || res.Probe != "gemini+youtube" {
			t.Fatalf("unexpected result: blocked=%v res=%+v", blocked, res)
		}
	})

	t.Run("contentRegion HK downgrades to geo_blocked", func(t *testing.T) {
		res, blocked := classifyYouTubeCrossCheck(http.StatusOK, "https://www.youtube.com/premium", `{"contentRegion":"HK"}`)
		if !blocked || res.Status != "geo_blocked" || res.Region != "HK" || res.Probe != "gemini+youtube" {
			t.Fatalf("unexpected result: blocked=%v res=%+v", blocked, res)
		}
	})

	t.Run("YouTube Premium unavailable text without CN or blocked region does not downgrade", func(t *testing.T) {
		_, blocked := classifyYouTubeCrossCheck(http.StatusOK, "https://www.youtube.com/premium", `YouTube Premium is not available in your country`)
		if blocked {
			t.Fatalf("expected non-CN unsupported YT Premium message not to downgrade")
		}
	})

	t.Run("normal JP response does not downgrade", func(t *testing.T) {
		_, blocked := classifyYouTubeCrossCheck(http.StatusOK, "https://www.youtube.com/premium", `{"contentRegion":"JP","INNERTUBE_CONTEXT_GL":"JP"}`)
		if blocked {
			t.Fatalf("expected JP response not to downgrade")
		}
	})
}

func TestParseGoogleProbeSpec(t *testing.T) {
	t.Run("defaults when empty", func(t *testing.T) {
		spec, err := parseGoogleProbeSpec(url.Values{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if spec.PrimaryURL != geminiProbeURL || spec.FallbackURL != googlePlayProbeURL || spec.CrossCheckURL != youtubePremiumProbeURL {
			t.Fatalf("unexpected defaults: %+v", spec)
		}
	})

	t.Run("explicit empty fallback and crosscheck disable them", func(t *testing.T) {
		q := url.Values{}
		q.Set("url", "https://example.com/probe")
		q.Set("fallback_url", "")
		q.Set("crosscheck_url", "")
		q.Set("region_regex", `"country":"([A-Z]{2,3})"`)
		q.Set("block_keywords", "google.cn, Not Supported")

		spec, err := parseGoogleProbeSpec(q)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if spec.PrimaryURL != "https://example.com/probe" || spec.FallbackURL != "" || spec.CrossCheckURL != "" {
			t.Fatalf("unexpected URLs: %+v", spec)
		}
		if spec.RegionRegex == nil || len(spec.BlockKeywords) != 2 || spec.BlockKeywords[1] != "not supported" {
			t.Fatalf("unexpected custom matchers: %+v", spec)
		}
	})

	t.Run("rejects invalid scheme", func(t *testing.T) {
		q := url.Values{}
		q.Set("url", "file:///etc/passwd")
		if _, err := parseGoogleProbeSpec(q); err == nil {
			t.Fatalf("expected error for file:// scheme")
		}
	})

	t.Run("rejects invalid regex or missing capture group", func(t *testing.T) {
		q := url.Values{}
		q.Set("region_regex", "[unclosed")
		if _, err := parseGoogleProbeSpec(q); err == nil {
			t.Fatalf("expected error for invalid regex")
		}

		q2 := url.Values{}
		q2.Set("region_regex", `"country":"[A-Z]{2}"`)
		if _, err := parseGoogleProbeSpec(q2); err == nil {
			t.Fatalf("expected error when capture group is missing")
		}
	})
}

func TestProbeGoogleRegionWithClient(t *testing.T) {
	t.Run("gemini ok and youtube clean returns ok without calling play", func(t *testing.T) {
		var playHits atomic.Int32
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`[null,2,1,200,"JPN"]\"45631641\":true`))
		}))
		defer geminiSrv.Close()

		playSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			playHits.Add(1)
			_, _ = w.Write([]byte(`{"zQmIje":"JP"}`))
		}))
		defer playSrv.Close()

		ytSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`{"contentRegion":"JP"}`))
		}))
		defer ytSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL:    geminiSrv.URL,
			FallbackURL:   playSrv.URL,
			CrossCheckURL: ytSrv.URL,
		})
		if res.Status != "ok" || res.Region != "JP" || res.Probe != "gemini" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if playHits.Load() != 0 {
			t.Fatalf("expected play server not to be called, got %d hits", playHits.Load())
		}
	})

	t.Run("gemini ok but youtube has www.google.cn downgrades to cn_blocked", func(t *testing.T) {
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`[null,2,1,200,"USA"]\"45631641\":true`))
		}))
		defer geminiSrv.Close()

		ytSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`<a href="https://www.google.cn/">CN</a>`))
		}))
		defer ytSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL:    geminiSrv.URL,
			CrossCheckURL: ytSrv.URL,
		})
		if res.Status != "cn_blocked" || res.Region != "CN" || res.Probe != "gemini+youtube" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("gemini ok and youtube 500 keeps gemini ok", func(t *testing.T) {
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`[null,2,1,200,"JPN"]\"45631641\":true`))
		}))
		defer geminiSrv.Close()

		ytSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			w.WriteHeader(stdhttp.StatusInternalServerError)
		}))
		defer ytSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL:    geminiSrv.URL,
			CrossCheckURL: ytSrv.URL,
		})
		if res.Status != "ok" || res.Region != "JP" || res.Probe != "gemini" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("gemini cn_blocked skips play and youtube", func(t *testing.T) {
		var playHits atomic.Int32
		var ytHits atomic.Int32
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`[null,2,1,200,"CHN"]`))
		}))
		defer geminiSrv.Close()

		playSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			playHits.Add(1)
		}))
		defer playSrv.Close()

		ytSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			ytHits.Add(1)
		}))
		defer ytSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL:    geminiSrv.URL,
			FallbackURL:   playSrv.URL,
			CrossCheckURL: ytSrv.URL,
		})
		if res.Status != "cn_blocked" || res.Region != "CN" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if playHits.Load() != 0 || ytHits.Load() != 0 {
			t.Fatalf("expected play and youtube to be skipped, got play=%d yt=%d", playHits.Load(), ytHits.Load())
		}
	})

	t.Run("gemini inconclusive falls back to play ok and runs youtube crosscheck", func(t *testing.T) {
		var ytHits atomic.Int32
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`<html>missing region</html>`))
		}))
		defer geminiSrv.Close()

		playSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`{"zQmIje":"US"}`))
		}))
		defer playSrv.Close()

		ytSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			ytHits.Add(1)
			_, _ = w.Write([]byte(`{"contentRegion":"US"}`))
		}))
		defer ytSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL:    geminiSrv.URL,
			FallbackURL:   playSrv.URL,
			CrossCheckURL: ytSrv.URL,
		})
		if res.Status != "ok" || !res.Supported || res.Region != "US" || res.Probe != "play" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if ytHits.Load() != 1 {
			t.Fatalf("expected youtube crosscheck once, got %d", ytHits.Load())
		}
	})

	t.Run("gemini inconclusive falls back to play cn_blocked and skips youtube", func(t *testing.T) {
		var ytHits atomic.Int32
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			w.WriteHeader(stdhttp.StatusTooManyRequests)
		}))
		defer geminiSrv.Close()

		playSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`{"zQmIje":"CN"}`))
		}))
		defer playSrv.Close()

		ytSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			ytHits.Add(1)
		}))
		defer ytSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL:    geminiSrv.URL,
			FallbackURL:   playSrv.URL,
			CrossCheckURL: ytSrv.URL,
		})
		if res.Status != "cn_blocked" || res.Region != "CN" || res.Probe != "play" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if ytHits.Load() != 0 {
			t.Fatalf("expected youtube crosscheck skipped, got %d hits", ytHits.Load())
		}
	})

	t.Run("disabled fallback and crosscheck only hit primary", func(t *testing.T) {
		var playHits atomic.Int32
		var ytHits atomic.Int32
		geminiSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`<html>unknown</html>`))
		}))
		defer geminiSrv.Close()

		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, googleProbeSpec{
			PrimaryURL: geminiSrv.URL,
		})
		if res.Status != "inconclusive" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if playHits.Load() != 0 || ytHits.Load() != 0 {
			t.Fatalf("unexpected extra hits")
		}
	})

	t.Run("custom region regex and block keywords", func(t *testing.T) {
		customSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`{"country":"SGP"}`))
		}))
		defer customSrv.Close()

		q := url.Values{}
		q.Set("url", customSrv.URL)
		q.Set("fallback_url", "")
		q.Set("crosscheck_url", "")
		q.Set("region_regex", `"country":"([A-Z]{2,3})"`)
		q.Set("block_keywords", "blocked-by-policy")

		spec, err := parseGoogleProbeSpec(q)
		if err != nil {
			t.Fatalf("unexpected parse error: %v", err)
		}
		client := http.Client{Timeout: 5 * time.Second}
		res := probeGoogleRegionWithClient(context.Background(), &client, spec)
		if res.Status != "ok" || res.Region != "SG" || res.Probe != "custom" {
			t.Fatalf("unexpected custom ok result: %+v", res)
		}

		blockedSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
			_, _ = w.Write([]byte(`{"country":"JPN","msg":"blocked-by-policy"}`))
		}))
		defer blockedSrv.Close()
		spec.PrimaryURL = blockedSrv.URL
		res2 := probeGoogleRegionWithClient(context.Background(), &client, spec)
		if res2.Status != "geo_blocked" || res2.Region != "JP" || res2.Probe != "custom" {
			t.Fatalf("unexpected custom blocked result: %+v", res2)
		}
	})
}

func TestParseGoogleCheckTimeout(t *testing.T) {
	if got := parseGoogleCheckTimeout(""); got != 10000*time.Millisecond {
		t.Fatalf("default timeout = %v, want 10s", got)
	}
	if got := parseGoogleCheckTimeout("500"); got != 1500*time.Millisecond {
		t.Fatalf("min clamped timeout = %v, want 1.5s", got)
	}
	if got := parseGoogleCheckTimeout("99999"); got != 20000*time.Millisecond {
		t.Fatalf("max clamped timeout = %v, want 20s", got)
	}
	if got := parseGoogleCheckTimeout("5000"); got != 5000*time.Millisecond {
		t.Fatalf("explicit timeout = %v, want 5s", got)
	}
}

func TestClassifyPrimaryCustomURL403IsInconclusiveNotGeoBlocked(t *testing.T) {
	spec := defaultGoogleProbeSpec()
	spec.PrimaryURL = "https://custom.example.com/region"
	spec.RegionRegex = regexp.MustCompile(`"region":"([A-Z]{2})"`)

	res := classifyPrimaryResponse(http.StatusForbidden, spec.PrimaryURL, "Forbidden", spec)
	if res.Status != "inconclusive" {
		t.Fatalf("expected custom URL HTTP 403 to be inconclusive, got %+v", res)
	}
}

func TestYouTubeCrossCheckIgnoresCountryPickerListAF(t *testing.T) {
	body := `<html><script>var countries=[{"countryCode":"AF"},{"countryCode":"US"}];</script></html>`
	if res, blocked := classifyYouTubeCrossCheck(http.StatusOK, "https://www.youtube.com/premium", body); blocked {
		t.Fatalf("expected country picker list with AF not to false-block clean node, got %+v", res)
	}
}

func TestGoogleCheckPhaseTimeouts(t *testing.T) {
	dialTimeout, tlsTimeout := googleCheckPhaseTimeouts(10 * time.Second)
	if dialTimeout != 4*time.Second || tlsTimeout != 4*time.Second {
		t.Fatalf("expected (4s, 4s) for 10s total, got (%v, %v)", dialTimeout, tlsTimeout)
	}
	dialTimeout, tlsTimeout = googleCheckPhaseTimeouts(2 * time.Second)
	if dialTimeout != 2*time.Second || tlsTimeout != 2*time.Second {
		t.Fatalf("expected (2s, 2s) for 2s total, got (%v, %v)", dialTimeout, tlsTimeout)
	}
}
