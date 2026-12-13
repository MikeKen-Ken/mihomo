package route

import "testing"

func TestMyanmarExitIsClassifiedGeoBlockedInGeminiProbe(t *testing.T) {
	body := `<html><body><script>AF_initDataCallback({key: 'ds:1', data:[null,2,1,200,"MMR",null,[45631641,null,true]]});</script></body></html>`
	res := classifyGeminiResponse(200, geminiProbeURL, body)
	if res.Supported || res.Status != "geo_blocked" || res.Region != "MM" {
		t.Fatalf("expected Myanmar (MMR->MM) exit to be geo_blocked, got %+v", res)
	}

	// Verify supported control region (JPN -> JP) still passes through the exact same classifier.
	jpBody := `<html><body><script>AF_initDataCallback({key: 'ds:1', data:[null,2,1,200,"JPN",null,[45631641,null,true]]});</script></body></html>`
	jpRes := classifyGeminiResponse(200, geminiProbeURL, jpBody)
	if !jpRes.Supported || jpRes.Status != "ok" || jpRes.Region != "JP" {
		t.Fatalf("expected Japan (JPN->JP) exit to be ok, got %+v", jpRes)
	}
}
