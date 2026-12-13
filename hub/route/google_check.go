package route

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
)

const (
	geminiProbeURL           = "https://gemini.google.com/?hl=en"
	googlePlayProbeURL       = "https://play.google.com/store/games"
	youtubePremiumProbeURL   = "https://www.youtube.com/premium"
	googleProbeUserAgent     = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	googleConsentCookie      = "SOCS=CAESHAgBEhJnd3NfMjAyNDA4MTEtMF9SQzIaAmVuIAEaBgiA5-61Bg"
	defaultGoogleCheckMillis = 10000
	minGoogleCheckMillis     = 1500
	maxGoogleCheckMillis     = 20000
	maxGoogleDialTimeout     = 4 * time.Second
	maxGoogleTLSTimeout      = 4 * time.Second
	maxGoogleCheckBodyBytes  = 2 * 1024 * 1024
	minFallbackBudget        = 1200 * time.Millisecond
	minCrossCheckBudget      = 1500 * time.Millisecond
	maxCustomPatternLen      = 256
)

var (
	geminiRegionRegex         = regexp.MustCompile(`,2,1,200,"([A-Z]{3})"`)
	geminiFlagRegex           = regexp.MustCompile(`(?i)(?:\\?"45631641\\?"\s*:\s*(true|false)|45631641\s*,\s*null\s*,\s*(true|false))`)
	googlePlayRegionRegex     = regexp.MustCompile(`"zQmIje"\s*:\s*"([A-Z]{2})"`)
	youtubeContentRegionRegex = regexp.MustCompile(`"contentRegion"\s*:\s*"([A-Z]{2})"`)
	youtubeInnertubeGLRegex   = regexp.MustCompile(`"INNERTUBE_CONTEXT_GL"\s*:\s*"([A-Z]{2})"`)
	youtubeCountryCodeRegex   = regexp.MustCompile(`"countryCode"\s*:\s*"([A-Z]{2})"`)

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
		"MM": true,
	}

	iso3ToIso2 = map[string]string{
		"ABW": "AW", "AFG": "AF", "AGO": "AO", "AIA": "AI", "ALA": "AX",
		"ALB": "AL", "AND": "AD", "ARE": "AE", "ARG": "AR", "ARM": "AM",
		"ASM": "AS", "ATA": "AQ", "ATF": "TF", "ATG": "AG", "AUS": "AU",
		"AUT": "AT", "AZE": "AZ", "BDI": "BI", "BEL": "BE", "BEN": "BJ",
		"BES": "BQ", "BFA": "BF", "BGD": "BD", "BGR": "BG", "BHR": "BH",
		"BHS": "BS", "BIH": "BA", "BLM": "BL", "BLR": "BY", "BLZ": "BZ",
		"BMU": "BM", "BOL": "BO", "BRA": "BR", "BRB": "BB", "BRN": "BN",
		"BTN": "BT", "BVT": "BV", "BWA": "BW", "CAF": "CF", "CAN": "CA",
		"CCK": "CC", "CHE": "CH", "CHL": "CL", "CHN": "CN", "CIV": "CI",
		"CMR": "CM", "COD": "CD", "COG": "CG", "COK": "CK", "COL": "CO",
		"COM": "KM", "CPV": "CV", "CRI": "CR", "CUB": "CU", "CUW": "CW",
		"CXR": "CX", "CYM": "KY", "CYP": "CY", "CZE": "CZ", "DEU": "DE",
		"DJI": "DJ", "DMA": "DM", "DNK": "DK", "DOM": "DO", "DZA": "DZ",
		"ECU": "EC", "EGY": "EG", "ERI": "ER", "ESH": "EH", "ESP": "ES",
		"EST": "EE", "ETH": "ET", "FIN": "FI", "FJI": "FJ", "FLK": "FK",
		"FRA": "FR", "FRO": "FO", "FSM": "FM", "GAB": "GA", "GBR": "GB",
		"GEO": "GE", "GGY": "GG", "GHA": "GH", "GIB": "GI", "GIN": "GN",
		"GLP": "GP", "GMB": "GM", "GNB": "GW", "GNQ": "GQ", "GRC": "GR",
		"GRD": "GD", "GRL": "GL", "GTM": "GT", "GUF": "GF", "GUM": "GU",
		"GUY": "GY", "HKG": "HK", "HMD": "HM", "HND": "HN", "HRV": "HR",
		"HTI": "HT", "HUN": "HU", "IDN": "ID", "IMN": "IM", "IND": "IN",
		"IOT": "IO", "IRL": "IE", "IRN": "IR", "IRQ": "IQ", "ISL": "IS",
		"ISR": "IL", "ITA": "IT", "JAM": "JM", "JEY": "JE", "JOR": "JO",
		"JPN": "JP", "KAZ": "KZ", "KEN": "KE", "KGZ": "KG", "KHM": "KH",
		"KIR": "KI", "KNA": "KN", "KOR": "KR", "KWT": "KW", "LAO": "LA",
		"LBN": "LB", "LBR": "LR", "LBY": "LY", "LCA": "LC", "LIE": "LI",
		"LKA": "LK", "LSO": "LS", "LTU": "LT", "LUX": "LU", "LVA": "LV",
		"MAC": "MO", "MAF": "MF", "MAR": "MA", "MCO": "MC", "MDA": "MD",
		"MDG": "MG", "MDV": "MV", "MEX": "MX", "MHL": "MH", "MKD": "MK",
		"MLI": "ML", "MLT": "MT", "MMR": "MM", "MNE": "ME", "MNG": "MN",
		"MNP": "MP", "MOZ": "MZ", "MRT": "MR", "MSR": "MS", "MTQ": "MQ",
		"MUS": "MU", "MWI": "MW", "MYS": "MY", "MYT": "YT", "NAM": "NA",
		"NCL": "NC", "NER": "NE", "NFK": "NF", "NGA": "NG", "NIC": "NI",
		"NIU": "NU", "NLD": "NL", "NOR": "NO", "NPL": "NP", "NRU": "NR",
		"NZL": "NZ", "OMN": "OM", "PAK": "PK", "PAN": "PA", "PCN": "PN",
		"PER": "PE", "PHL": "PH", "PLW": "PW", "PNG": "PG", "POL": "PL",
		"PRI": "PR", "PRK": "KP", "PRT": "PT", "PRY": "PY", "PSE": "PS",
		"PYF": "PF", "QAT": "QA", "REU": "RE", "ROU": "RO", "RUS": "RU",
		"RWA": "RW", "SAU": "SA", "SDN": "SD", "SEN": "SN", "SGP": "SG",
		"SGS": "GS", "SHN": "SH", "SJM": "SJ", "SLB": "SB", "SLE": "SL",
		"SLV": "SV", "SMR": "SM", "SOM": "SO", "SPM": "PM", "SRB": "RS",
		"SSD": "SS", "STP": "ST", "SUR": "SR", "SVK": "SK", "SVN": "SI",
		"SWE": "SE", "SWZ": "SZ", "SXM": "SX", "SYC": "SC", "SYR": "SY",
		"TCA": "TC", "TCD": "TD", "TGO": "TG", "THA": "TH", "TJK": "TJ",
		"TKL": "TK", "TKM": "TM", "TLS": "TL", "TON": "TO", "TTO": "TT",
		"TUN": "TN", "TUR": "TR", "TUV": "TV", "TWN": "TW", "TZA": "TZ",
		"UGA": "UG", "UKR": "UA", "UMI": "UM", "URY": "UY", "USA": "US",
		"UZB": "UZ", "VAT": "VA", "VCT": "VC", "VEN": "VE", "VGB": "VG",
		"VIR": "VI", "VNM": "VN", "VUT": "VU", "WLF": "WF", "WSM": "WS",
		"XKX": "XK", "YEM": "YE", "ZAF": "ZA", "ZMB": "ZM", "ZWE": "ZW",
	}

	geminiSupportedRegions = map[string]bool{
		"AD": true, "AE": true, "AG": true, "AI": true, "AL": true,
		"AM": true, "AO": true, "AQ": true, "AR": true, "AS": true,
		"AT": true, "AU": true, "AW": true, "AX": true, "AZ": true,
		"BA": true, "BB": true, "BD": true, "BE": true, "BF": true,
		"BG": true, "BH": true, "BI": true, "BJ": true, "BL": true,
		"BM": true, "BN": true, "BO": true, "BQ": true, "BR": true,
		"BS": true, "BT": true, "BW": true, "BZ": true, "CA": true,
		"CC": true, "CD": true, "CF": true, "CG": true, "CH": true,
		"CI": true, "CK": true, "CL": true, "CM": true, "CO": true,
		"CR": true, "CV": true, "CW": true, "CX": true, "CY": true,
		"CZ": true, "DE": true, "DJ": true, "DK": true, "DM": true,
		"DO": true, "DZ": true, "EC": true, "EE": true, "EG": true,
		"EH": true, "ER": true, "ES": true, "ET": true, "FI": true,
		"FJ": true, "FK": true, "FM": true, "FO": true, "FR": true,
		"GA": true, "GB": true, "GD": true, "GE": true, "GF": true,
		"GG": true, "GH": true, "GI": true, "GL": true, "GM": true,
		"GN": true, "GP": true, "GQ": true, "GR": true, "GS": true,
		"GT": true, "GU": true, "GW": true, "GY": true, "HM": true,
		"HN": true, "HR": true, "HT": true, "HU": true, "ID": true,
		"IE": true, "IL": true, "IM": true, "IN": true, "IO": true,
		"IQ": true, "IS": true, "IT": true, "JE": true, "JM": true,
		"JO": true, "JP": true, "KE": true, "KG": true, "KH": true,
		"KI": true, "KM": true, "KN": true, "KR": true, "KW": true,
		"KY": true, "KZ": true, "LA": true, "LB": true, "LC": true,
		"LI": true, "LK": true, "LR": true, "LS": true, "LT": true,
		"LU": true, "LV": true, "LY": true, "MA": true, "MC": true,
		"MD": true, "ME": true, "MF": true, "MG": true, "MH": true,
		"MK": true, "ML": true, "MN": true, "MP": true,
		"MQ": true, "MR": true, "MS": true, "MT": true, "MU": true,
		"MV": true, "MW": true, "MX": true, "MY": true, "MZ": true,
		"NA": true, "NC": true, "NE": true, "NF": true, "NG": true,
		"NI": true, "NL": true, "NO": true, "NP": true, "NR": true,
		"NU": true, "NZ": true, "OM": true, "PA": true, "PE": true,
		"PF": true, "PG": true, "PH": true, "PK": true, "PL": true,
		"PM": true, "PN": true, "PR": true, "PS": true, "PT": true,
		"PW": true, "PY": true, "QA": true, "RE": true, "RO": true,
		"RS": true, "RW": true, "SA": true, "SB": true, "SC": true,
		"SD": true, "SE": true, "SG": true, "SH": true, "SI": true,
		"SJ": true, "SK": true, "SL": true, "SM": true, "SN": true,
		"SO": true, "SR": true, "SS": true, "ST": true, "SV": true,
		"SX": true, "SZ": true, "TC": true, "TD": true, "TF": true,
		"TG": true, "TH": true, "TJ": true, "TK": true, "TL": true,
		"TM": true, "TN": true, "TO": true, "TR": true, "TT": true,
		"TV": true, "TW": true, "TZ": true, "UA": true, "UG": true,
		"UM": true, "US": true, "UY": true, "UZ": true, "VA": true,
		"VC": true, "VG": true, "VI": true, "VN": true, "VU": true,
		"WF": true, "WS": true, "XK": true, "YE": true, "YT": true,
		"ZA": true, "ZM": true, "ZW": true,
	}
)

type googleCheckResult struct {
	Status     string `json:"status"` // "ok" | "cn_blocked" | "geo_blocked" | "inconclusive" | "unreachable"
	Supported  bool   `json:"supported"`
	Region     string `json:"region,omitempty"`
	Probe      string `json:"probe,omitempty"` // "gemini" | "play" | "gemini+youtube" | "custom" | etc.
	Reason     string `json:"reason,omitempty"`
	Error      string `json:"error,omitempty"`
	HTTPStatus int    `json:"httpStatus,omitempty"`
	LatencyMs  int64  `json:"latencyMs"`
}

type googleProbeSpec struct {
	PrimaryURL    string
	FallbackURL   string
	CrossCheckURL string
	RegionRegex   *regexp.Regexp
	BlockKeywords []string
}

func defaultGoogleProbeSpec() googleProbeSpec {
	return googleProbeSpec{
		PrimaryURL:    geminiProbeURL,
		FallbackURL:   googlePlayProbeURL,
		CrossCheckURL: youtubePremiumProbeURL,
	}
}

func validateProbeURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid probe URL %q: %w", trimmed, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if (scheme != "http" && scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("probe URL %q must use http/https with a host", trimmed)
	}
	return trimmed, nil
}

func parseGoogleProbeSpec(q url.Values) (googleProbeSpec, error) {
	spec := defaultGoogleProbeSpec()

	if q.Has("url") {
		raw := strings.TrimSpace(q.Get("url"))
		if raw != "" {
			validated, err := validateProbeURL(raw)
			if err != nil {
				return googleProbeSpec{}, err
			}
			spec.PrimaryURL = validated
		}
	}

	if q.Has("fallback_url") {
		raw := strings.TrimSpace(q.Get("fallback_url"))
		if raw == "" {
			spec.FallbackURL = ""
		} else {
			validated, err := validateProbeURL(raw)
			if err != nil {
				return googleProbeSpec{}, err
			}
			spec.FallbackURL = validated
		}
	}

	if q.Has("crosscheck_url") {
		raw := strings.TrimSpace(q.Get("crosscheck_url"))
		if raw == "" {
			spec.CrossCheckURL = ""
		} else {
			validated, err := validateProbeURL(raw)
			if err != nil {
				return googleProbeSpec{}, err
			}
			spec.CrossCheckURL = validated
		}
	}

	if rawRegex := strings.TrimSpace(q.Get("region_regex")); rawRegex != "" {
		if len(rawRegex) > maxCustomPatternLen {
			return googleProbeSpec{}, fmt.Errorf("region_regex exceeds max length (%d)", maxCustomPatternLen)
		}
		compiled, err := regexp.Compile(rawRegex)
		if err != nil {
			return googleProbeSpec{}, fmt.Errorf("invalid region_regex: %w", err)
		}
		if compiled.NumSubexp() < 1 {
			return googleProbeSpec{}, fmt.Errorf("region_regex must contain at least 1 capture group for the region code")
		}
		spec.RegionRegex = compiled
	}

	if rawKeywords := strings.TrimSpace(q.Get("block_keywords")); rawKeywords != "" {
		parts := strings.FieldsFunc(rawKeywords, func(r rune) bool {
			return r == ',' || r == '\n' || r == '\r'
		})
		for _, part := range parts {
			kw := strings.ToLower(strings.TrimSpace(part))
			if kw != "" {
				spec.BlockKeywords = append(spec.BlockKeywords, kw)
			}
		}
	}

	return spec, nil
}

func isGoogleSupportedRegion(alpha2 string) bool {
	return geminiSupportedRegions[alpha2] && !unsupportedGoogleRegions[alpha2]
}

func isConsentCookieHost(host string) bool {
	host = strings.ToLower(host)
	return host == "google.com" ||
		strings.HasSuffix(host, ".google.com") ||
		host == "youtube.com" ||
		strings.HasSuffix(host, ".youtube.com")
}

func normalizeRegionCode(raw string) string {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if len(upper) == 3 {
		if mapped, ok := iso3ToIso2[upper]; ok {
			return mapped
		}
	}
	return upper
}

func extractGeminiRegion(body string) (alpha2 string, alpha3 string) {
	if match := geminiRegionRegex.FindStringSubmatch(body); len(match) == 2 {
		raw := match[1]
		if mapped, ok := iso3ToIso2[raw]; ok {
			return mapped, raw
		}
		return "", raw
	}
	return "", ""
}

func extractGeminiAvailabilityFlag(body string) (present bool, enabled bool) {
	if match := geminiFlagRegex.FindStringSubmatch(body); len(match) == 3 {
		val := strings.ToLower(match[1])
		if val == "" {
			val = strings.ToLower(match[2])
		}
		return true, val == "true"
	}
	return false, false
}

func extractGooglePlayRegion(body string) string {
	if match := googlePlayRegionRegex.FindStringSubmatch(body); len(match) == 2 {
		return match[1]
	}
	return ""
}

func extractYouTubeRegion(body string) string {
	for _, re := range []*regexp.Regexp{
		youtubeContentRegionRegex,
		youtubeInnertubeGLRegex,
	} {
		if match := re.FindStringSubmatch(body); len(match) == 2 {
			return match[1]
		}
	}
	return ""
}

func extractAnyKnownRegion(body string, customRegex *regexp.Regexp) string {
	if customRegex != nil {
		if match := customRegex.FindStringSubmatch(body); len(match) >= 2 {
			if region := normalizeRegionCode(match[1]); region != "" {
				return region
			}
		}
	}
	if region, _ := extractGeminiRegion(body); region != "" {
		return region
	}
	if region := extractGooglePlayRegion(body); region != "" {
		return region
	}
	return extractYouTubeRegion(body)
}

func classifyCommonInterstitial(statusCode int, finalURL string, body string, probe string) (googleCheckResult, bool) {
	parsedURL, _ := url.Parse(finalURL)
	host := ""
	path := ""
	if parsedURL != nil {
		host = strings.ToLower(parsedURL.Hostname())
		path = strings.ToLower(parsedURL.Path)
	}

	if host == "consent.google.com" {
		return googleCheckResult{
			Status:     "inconclusive",
			Supported:  false,
			Probe:      probe,
			Reason:     "redirected to Google consent page",
			HTTPStatus: statusCode,
		}, true
	}

	lowerBody := strings.ToLower(body)
	if statusCode == http.StatusTooManyRequests ||
		strings.Contains(path, "/sorry") ||
		strings.Contains(lowerBody, "unusual traffic from your computer network") {
		return googleCheckResult{
			Status:     "inconclusive",
			Supported:  false,
			Probe:      probe,
			Reason:     "Google rate limit or CAPTCHA",
			HTTPStatus: statusCode,
		}, true
	}

	return googleCheckResult{}, false
}

func matchBlockKeywords(statusCode int, finalURL string, body string, probe string, keywords []string, customRegex *regexp.Regexp) (googleCheckResult, bool) {
	if len(keywords) == 0 {
		return googleCheckResult{}, false
	}
	lowerURL := strings.ToLower(finalURL)
	lowerBody := strings.ToLower(body)
	for _, kw := range keywords {
		if strings.Contains(lowerBody, kw) || strings.Contains(lowerURL, kw) {
			region := extractAnyKnownRegion(body, customRegex)
			if strings.Contains(kw, "google.cn") || region == "CN" {
				return googleCheckResult{
					Status:     "cn_blocked",
					Supported:  false,
					Region:     "CN",
					Probe:      probe,
					Reason:     fmt.Sprintf("Matched block keyword %q", kw),
					HTTPStatus: statusCode,
				}, true
			}
			return googleCheckResult{
				Status:     "geo_blocked",
				Supported:  false,
				Region:     region,
				Probe:      probe,
				Reason:     fmt.Sprintf("Matched block keyword %q", kw),
				HTTPStatus: statusCode,
			}, true
		}
	}
	return googleCheckResult{}, false
}

func classifyWithCustomRules(statusCode int, finalURL string, body string, probe string, spec googleProbeSpec) (googleCheckResult, bool) {
	if spec.RegionRegex == nil && len(spec.BlockKeywords) == 0 {
		return googleCheckResult{}, false
	}

	if res, matched := classifyCommonInterstitial(statusCode, finalURL, body, probe); matched {
		return res, true
	}

	if res, matched := matchBlockKeywords(statusCode, finalURL, body, probe, spec.BlockKeywords, spec.RegionRegex); matched {
		return res, true
	}

	if spec.RegionRegex != nil {
		if match := spec.RegionRegex.FindStringSubmatch(body); len(match) >= 2 {
			region := normalizeRegionCode(match[1])
			if region == "CN" {
				return googleCheckResult{
					Status:     "cn_blocked",
					Supported:  false,
					Region:     "CN",
					Probe:      probe,
					Reason:     "Custom probe detected region CN",
					HTTPStatus: statusCode,
				}, true
			}
			if region != "" && !isGoogleSupportedRegion(region) {
				return googleCheckResult{
					Status:     "geo_blocked",
					Supported:  false,
					Region:     region,
					Probe:      probe,
					Reason:     fmt.Sprintf("Custom probe region %s is not supported", region),
					HTTPStatus: statusCode,
				}, true
			}
			if statusCode == http.StatusOK && region != "" && isGoogleSupportedRegion(region) {
				return googleCheckResult{
					Status:     "ok",
					Supported:  true,
					Region:     region,
					Probe:      probe,
					Reason:     fmt.Sprintf("Custom probe OK (%s)", region),
					HTTPStatus: statusCode,
				}, true
			}
			return googleCheckResult{
				Status:     "inconclusive",
				Supported:  false,
				Region:     region,
				Probe:      probe,
				Reason:     fmt.Sprintf("Custom probe inconclusive response (HTTP %d)", statusCode),
				HTTPStatus: statusCode,
			}, true
		}
	}

	return googleCheckResult{}, false
}

func classifyGeminiResponse(statusCode int, finalURL string, body string) googleCheckResult {
	if res, matched := classifyCommonInterstitial(statusCode, finalURL, body, "gemini"); matched {
		return res
	}

	region, rawISO3 := extractGeminiRegion(body)
	diagRegion := region
	if diagRegion == "" {
		diagRegion = rawISO3
	}
	flagPresent, flagEnabled := extractGeminiAvailabilityFlag(body)

	lowerURL := strings.ToLower(finalURL)
	if strings.Contains(lowerURL, "google.cn") ||
		strings.Contains(body, "www.google.cn") ||
		region == "CN" {
		return googleCheckResult{
			Status:     "cn_blocked",
			Supported:  false,
			Region:     "CN",
			Probe:      "gemini",
			Reason:     "Gemini detected region CN",
			HTTPStatus: statusCode,
		}
	}

	if statusCode == http.StatusForbidden {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     diagRegion,
			Probe:      "gemini",
			Reason:     "Gemini blocked request (HTTP 403)",
			HTTPStatus: statusCode,
		}
	}

	if strings.Contains(lowerURL, "/unavailable") {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     diagRegion,
			Probe:      "gemini",
			Reason:     "Gemini unavailable in this region",
			HTTPStatus: statusCode,
		}
	}

	if region != "" && !isGoogleSupportedRegion(region) {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     region,
			Probe:      "gemini",
			Reason:     fmt.Sprintf("Gemini region %s is not supported", region),
			HTTPStatus: statusCode,
		}
	}

	if flagPresent && !flagEnabled {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     diagRegion,
			Probe:      "gemini",
			Reason:     "Gemini unavailable (flag 45631641=false)",
			HTTPStatus: statusCode,
		}
	}

	if statusCode == http.StatusOK && region != "" && isGoogleSupportedRegion(region) {
		return googleCheckResult{
			Status:     "ok",
			Supported:  true,
			Region:     region,
			Probe:      "gemini",
			Reason:     fmt.Sprintf("Gemini OK (%s)", region),
			HTTPStatus: statusCode,
		}
	}

	return googleCheckResult{
		Status:     "inconclusive",
		Supported:  false,
		Region:     diagRegion,
		Probe:      "gemini",
		Reason:     fmt.Sprintf("Gemini inconclusive response (HTTP %d)", statusCode),
		HTTPStatus: statusCode,
	}
}

func classifyGooglePlayResponse(statusCode int, finalURL string, body string) googleCheckResult {
	if res, matched := classifyCommonInterstitial(statusCode, finalURL, body, "play"); matched {
		return res
	}

	region := extractGooglePlayRegion(body)
	lowerURL := strings.ToLower(finalURL)
	if region == "CN" || strings.Contains(lowerURL, "google.cn") || strings.Contains(body, "www.google.cn") {
		return googleCheckResult{
			Status:     "cn_blocked",
			Supported:  false,
			Region:     "CN",
			Probe:      "play",
			Reason:     "Google Play detected region CN",
			HTTPStatus: statusCode,
		}
	}

	if region != "" && !isGoogleSupportedRegion(region) {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     region,
			Probe:      "play",
			Reason:     fmt.Sprintf("Google Play region %s is not supported", region),
			HTTPStatus: statusCode,
		}
	}

	if statusCode == http.StatusOK && region != "" && isGoogleSupportedRegion(region) {
		return googleCheckResult{
			Status:     "ok",
			Supported:  true,
			Region:     region,
			Probe:      "play",
			Reason:     fmt.Sprintf("Google Play OK (%s, fallback)", region),
			HTTPStatus: statusCode,
		}
	}

	return googleCheckResult{
		Status:     "inconclusive",
		Supported:  false,
		Region:     region,
		Probe:      "play",
		Reason:     fmt.Sprintf("Google Play inconclusive response (HTTP %d)", statusCode),
		HTTPStatus: statusCode,
	}
}

// classifyYouTubeCrossCheck only flags hard, unambiguous CN/unsupported evidence
// (www.google.cn or explicit CN/HK/etc. region tag) so half-CN IPs are caught
// without false-positiving on countries where YouTube Premium is merely not sold.
func classifyYouTubeCrossCheck(statusCode int, finalURL string, body string) (googleCheckResult, bool) {
	if _, matched := classifyCommonInterstitial(statusCode, finalURL, body, "gemini+youtube"); matched {
		return googleCheckResult{}, false
	}
	lowerURL := strings.ToLower(finalURL)
	if strings.Contains(lowerURL, "google.cn") || strings.Contains(body, "www.google.cn") {
		return googleCheckResult{
			Status:     "cn_blocked",
			Supported:  false,
			Region:     "CN",
			Probe:      "gemini+youtube",
			Reason:     "YouTube detected www.google.cn (half-CN IP)",
			HTTPStatus: statusCode,
		}, true
	}

	ytRegion := extractYouTubeRegion(body)
	if ytRegion == "CN" {
		return googleCheckResult{
			Status:     "cn_blocked",
			Supported:  false,
			Region:     "CN",
			Probe:      "gemini+youtube",
			Reason:     "YouTube detected region CN",
			HTTPStatus: statusCode,
		}, true
	}

	if ytRegion != "" && unsupportedGoogleRegions[ytRegion] {
		return googleCheckResult{
			Status:     "geo_blocked",
			Supported:  false,
			Region:     ytRegion,
			Probe:      "gemini+youtube",
			Reason:     fmt.Sprintf("YouTube detected unsupported region %s", ytRegion),
			HTTPStatus: statusCode,
		}, true
	}

	return googleCheckResult{}, false
}

func isGeminiPrimaryURL(rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	return strings.EqualFold(parsed.Hostname(), "gemini.google.com")
}

func classifyPrimaryResponse(statusCode int, finalURL string, body string, spec googleProbeSpec) googleCheckResult {
	if res, matched := classifyWithCustomRules(statusCode, finalURL, body, "custom", spec); matched {
		return res
	}

	if !isGeminiPrimaryURL(spec.PrimaryURL) && (spec.RegionRegex != nil || len(spec.BlockKeywords) > 0) {
		if res, matched := classifyCommonInterstitial(statusCode, finalURL, body, "custom"); matched {
			return res
		}
		return googleCheckResult{
			Status:     "inconclusive",
			Supported:  false,
			Probe:      "custom",
			Reason:     fmt.Sprintf("Custom probe inconclusive response (HTTP %d)", statusCode),
			HTTPStatus: statusCode,
		}
	}

	geminiRes := classifyGeminiResponse(statusCode, finalURL, body)
	if geminiRes.Status != "inconclusive" {
		return geminiRes
	}

	if statusCode == http.StatusOK && !isGeminiPrimaryURL(spec.PrimaryURL) {
		playRes := classifyGooglePlayResponse(statusCode, finalURL, body)
		if playRes.Status != "inconclusive" {
			return playRes
		}
		if ytRes, blocked := classifyYouTubeCrossCheck(statusCode, finalURL, body); blocked {
			return ytRes
		}
	}

	return geminiRes
}

func classifyFallbackResponse(statusCode int, finalURL string, body string, spec googleProbeSpec) googleCheckResult {
	if res, matched := classifyWithCustomRules(statusCode, finalURL, body, "custom-fallback", spec); matched {
		return res
	}
	return classifyGooglePlayResponse(statusCode, finalURL, body)
}

func applyGoogleProbeHeaders(req *http.Request) {
	req.Header.Set("User-Agent", googleProbeUserAgent)
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	if req.URL != nil && isConsentCookieHost(req.URL.Hostname()) {
		req.Header.Set("Cookie", googleConsentCookie)
	} else {
		req.Header.Del("Cookie")
	}
}

func fetchGoogleProbePage(ctx context.Context, client *http.Client, targetURL string) (statusCode int, finalURL string, body string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, targetURL, "", err
	}
	applyGoogleProbeHeaders(req)

	resp, err := client.Do(req)
	if err != nil {
		return 0, targetURL, "", err
	}
	defer resp.Body.Close()

	finalURL = targetURL
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxGoogleCheckBodyBytes))
	if err != nil {
		return resp.StatusCode, finalURL, "", err
	}

	if len(bodyBytes) > 0 {
		body = unsafe.String(unsafe.SliceData(bodyBytes), len(bodyBytes))
	}
	return resp.StatusCode, finalURL, body, nil
}

func probeGoogleRegionWithClient(ctx context.Context, client *http.Client, spec googleProbeSpec) googleCheckResult {
	statusCode, finalURL, body, err := fetchGoogleProbePage(ctx, client, spec.PrimaryURL)
	if err != nil {
		return googleCheckResult{
			Status:     "unreachable",
			Supported:  false,
			Probe:      "gemini",
			Error:      err.Error(),
			HTTPStatus: statusCode,
		}
	}

	res := classifyPrimaryResponse(statusCode, finalURL, body, spec)

	if res.Status == "inconclusive" && spec.FallbackURL != "" {
		deadline, hasDeadline := ctx.Deadline()
		if !hasDeadline || time.Until(deadline) >= minFallbackBudget {
			playStatus, playFinalURL, playBody, playErr := fetchGoogleProbePage(ctx, client, spec.FallbackURL)
			if playErr == nil {
				playRes := classifyFallbackResponse(playStatus, playFinalURL, playBody, spec)
				if playRes.Status == "ok" || playRes.Status == "cn_blocked" || playRes.Status == "geo_blocked" {
					res = playRes
				}
			}
		}
	}

	if res.Status == "ok" && spec.CrossCheckURL != "" {
		deadline, hasDeadline := ctx.Deadline()
		if !hasDeadline || time.Until(deadline) >= minCrossCheckBudget {
			ytStatus, ytFinalURL, ytBody, ytErr := fetchGoogleProbePage(ctx, client, spec.CrossCheckURL)
			if ytErr == nil {
				if downgraded, blocked := classifyYouTubeCrossCheck(ytStatus, ytFinalURL, ytBody); blocked {
					return downgraded
				}
				if downgraded, blocked := matchBlockKeywords(ytStatus, ytFinalURL, ytBody, "gemini+youtube", spec.BlockKeywords, spec.RegionRegex); blocked {
					return downgraded
				}
			}
		}
	}

	return res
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

func googleCheckPhaseTimeouts(total time.Duration) (dialTimeout, tlsTimeout time.Duration) {
	dialTimeout = min(total, maxGoogleDialTimeout)
	tlsTimeout = min(total, maxGoogleTLSTimeout)
	return dialTimeout, tlsTimeout
}

func getProxyGoogleCheck(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	timeout := parseGoogleCheckTimeout(r.URL.Query().Get("timeout"))
	dialTimeout, tlsTimeout := googleCheckPhaseTimeouts(timeout)
	spec, err := parseGoogleProbeSpec(r.URL.Query())
	if err != nil {
		render.JSON(w, r, googleCheckResult{
			Status:    "inconclusive",
			Supported: false,
			Probe:     "custom",
			Reason:    err.Error(),
			Error:     err.Error(),
			LatencyMs: time.Since(start).Milliseconds(),
		})
		return
	}

	proxy := r.Context().Value(CtxKeyProxy).(C.Proxy)
	baseCtx := C.WithSuppressGroupOutboundFailureStats(r.Context())
	ctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		render.JSON(w, r, googleCheckResult{
			Status:    "unreachable",
			Supported: false,
			Probe:     "gemini",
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
			dctx, dcancel := context.WithTimeout(dialCtx, dialTimeout)
			defer dcancel()
			return proxy.DialContext(dctx, &meta)
		},
		TLSHandshakeTimeout: tlsTimeout,
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
		MaxIdleConnsPerHost: 2,
		IdleConnTimeout:     5 * time.Second,
	}
	// Keep Jar nil so every probe runs strictly anonymously like an incognito tab.
	client := http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("stopped after 5 redirects")
			}
			applyGoogleProbeHeaders(req)
			return nil
		},
	}
	defer func() {
		client.CloseIdleConnections()
		transport.CloseHttp2Connections()
	}()

	res := probeGoogleRegionWithClient(ctx, &client, spec)
	res.LatencyMs = time.Since(start).Milliseconds()
	render.JSON(w, r, res)
}
