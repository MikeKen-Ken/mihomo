package route

import "testing"

func TestClassifyYouTubePremiumResponse(t *testing.T) {
	tests := []struct {
		name          string
		statusCode    int
		body          string
		wantStatus    string
		wantSupported bool
		wantRegion    string
	}{
		{
			name:          "cn_blocked even when INNERTUBE_CONTEXT_GL falls back to US",
			statusCode:    200,
			body:          `{"GL":"US","INNERTUBE_CONTEXT_GL":"US","title":{"content":"YouTube Premium is not available in your country"}}`,
			wantStatus:    "cn_blocked",
			wantSupported: false,
			wantRegion:    "CN",
		},
		{
			name:          "geo_blocked HK without banner",
			statusCode:    200,
			body:          `{"INNERTUBE_CONTEXT_GL":"HK","ytInitialData":{}}`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "HK",
		},
		{
			name:          "geo_blocked RU without banner",
			statusCode:    200,
			body:          `{"INNERTUBE_CONTEXT_GL":"RU","ytInitialData":{}}`,
			wantStatus:    "geo_blocked",
			wantSupported: false,
			wantRegion:    "RU",
		},
		{
			name:          "normal US page",
			statusCode:    200,
			body:          `{"INNERTUBE_CONTEXT_GL":"US"}<div>Get YouTube Premium</div>`,
			wantStatus:    "ok",
			wantSupported: true,
			wantRegion:    "US",
		},
		{
			name:          "normal JP page",
			statusCode:    200,
			body:          `{"INNERTUBE_CONTEXT_GL":"JP"}<script>var ytInitialData = {};</script>`,
			wantStatus:    "ok",
			wantSupported: true,
			wantRegion:    "JP",
		},
		{
			name:          "rate limited or captcha without GL",
			statusCode:    429,
			body:          `<html>Too Many Requests</html>`,
			wantStatus:    "inconclusive",
			wantSupported: false,
			wantRegion:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyYouTubePremiumResponse(tc.statusCode, tc.body)
			if got.Status != tc.wantStatus {
				t.Fatalf("Status = %q, want %q", got.Status, tc.wantStatus)
			}
			if got.Supported != tc.wantSupported {
				t.Fatalf("Supported = %v, want %v", got.Supported, tc.wantSupported)
			}
			if got.Region != tc.wantRegion {
				t.Fatalf("Region = %q, want %q", got.Region, tc.wantRegion)
			}
		})
	}
}
