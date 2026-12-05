package vpn_orchestrator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestDetectClientFamilyAndGroup(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		userAgent  string
		xClient    string
		wantGroup  clientGroup
		wantFamily clientFamily
	}{
		{"c=happ без заголовков", "?c=happ", "", "", clientGroupHapp, clientFamilyHapp},
		{"c=happ + X-Client INCY", "?c=happ", "", "INCY", clientGroupHapp, clientFamilyIncy},
		{"c=happ + Incy UA", "?c=happ", "Incy/1.2", "", clientGroupHapp, clientFamilyIncy},
		{"c=xray без UA -> v2RayTun", "?c=xray", "", "", clientGroupXray, clientFamilyV2RayTun},
		{"c=xray + Streisand UA", "?c=xray", "Streisand/1.0", "", clientGroupXray, clientFamilyStreisand},
		{"чистый URL + Happ UA", "", "Happ/4.13.0/ios", "", clientGroupHapp, clientFamilyHapp},
		{"чистый URL + X-Client INCY", "", "Mozilla/5.0", "INCY", clientGroupHapp, clientFamilyIncy},
		{"чистый URL + v2raytun UA", "", "v2raytun/ios", "", clientGroupXray, clientFamilyV2RayTun},
		{"чистый URL + Streisand UA", "", "Streisand/1.0", "", clientGroupXray, clientFamilyStreisand},
		{"чистый URL без UA", "", "", "", clientGroupXray, clientFamilyUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/sub/tok"+tt.query, nil)
			if tt.userAgent != "" {
				r.Header.Set("User-Agent", tt.userAgent)
			}
			if tt.xClient != "" {
				r.Header.Set("X-Client", tt.xClient)
			}
			if got := detectClientGroup(r); got != tt.wantGroup {
				t.Errorf("detectClientGroup() = %v, want %v", got, tt.wantGroup)
			}
			if got := detectClientFamily(r); got != tt.wantFamily {
				t.Errorf("detectClientFamily() = %v, want %v", got, tt.wantFamily)
			}
		})
	}
}

func TestBuildXHTTPExtraV2AndFragmentationPerClient(t *testing.T) {
	extraJSON, err := buildXHTTPExtraV2(
		"100-1000", 1000000, "500000-1000000", "10-50", true, true,
		`{"maxConcurrency":"16-32","cMaxReuseTimes":"64-128","hKeepAlivePeriod":1800}`,
	)
	if err != nil {
		t.Fatalf("buildXHTTPExtraV2 failed: %v", err)
	}
	var extra map[string]any
	if err := json.Unmarshal([]byte(extraJSON), &extra); err != nil {
		t.Fatalf("unmarshal extra: %v", err)
	}
	if extra["scMaxEachPostBytes"] != "500000-1000000" {
		t.Errorf("scMaxEachPostBytes = %v, want range expression", extra["scMaxEachPostBytes"])
	}
	if extra["noGRPCHeader"] != true {
		t.Errorf("noGRPCHeader = %v, want true", extra["noGRPCHeader"])
	}

	ep := XHTTPEndpoint{
		XHTTPKey: "cas-main-1-xhttp", ServerKey: "cas-main-1", Enabled: true, SortOrder: 20,
		InboundTag: "vless-xhttp-in", Address: "cas.race-src.com", ServerName: "cas.race-src.com",
		Host: "cas.race-src.com", Port: 443, Path: "/c5ac9b32fcca28c3", Mode: "stream-one",
		Fingerprint: "chrome", ALPN: "h2", Remarks: "US XHTTP",
		XPaddingBytes: "100-1000", ScMaxEachPostBytesExpr: "500000-1000000",
		ScMinPostsIntervalMs: "10-50", NoGRPCHeader: true,
		FragmentLength: "10-30", FragmentInterval: "5-10", FragmentPackets: "tlshello",
	}

	happURL := BuildXHTTPVLESSURLForClient(ep, testUUID, clientFamilyHapp)
	if !strings.Contains(happURL, "fragment=10-30,5-10,tlshello") {
		t.Errorf("Happ URL missing unescaped fragment param: %s", happURL)
	}

	incyURL := BuildXHTTPVLESSURLForClient(ep, testUUID, clientFamilyIncy)
	uIncy, err := url.Parse(incyURL)
	if err != nil {
		t.Fatalf("parse Incy URL: %v", err)
	}
	qIncy := uIncy.Query()
	if qIncy.Get("fragmentPackets") != "tlshello" || qIncy.Get("fragmentLength") != "10-30" || qIncy.Get("fragmentInterval") != "5-10" {
		t.Errorf("Incy URL fragment query params wrong: %s", incyURL)
	}
	if qIncy.Has("fragment") || qIncy.Has("fm") {
		t.Errorf("Incy URL should not carry Happ/v2RayTun fragment keys: %s", incyURL)
	}

	v2URL := BuildXHTTPVLESSURLForClient(ep, testUUID, clientFamilyV2RayTun)
	uV2, err := url.Parse(v2URL)
	if err != nil {
		t.Fatalf("parse v2RayTun URL: %v", err)
	}
	qV2 := uV2.Query()
	if qV2.Has("fragment") {
		t.Errorf("v2RayTun URL should use fm instead of fragment: %s", v2URL)
	}
	var fm finalMaskPayload
	if err := json.Unmarshal([]byte(qV2.Get("fm")), &fm); err != nil {
		t.Fatalf("unmarshal fm: %v (%s)", err, qV2.Get("fm"))
	}
	if len(fm.TCP) != 1 || fm.TCP[0].Type != "fragment" || fm.TCP[0].Settings.Packets != "tlshello" ||
		len(fm.TCP[0].Settings.Lengths) != 1 || fm.TCP[0].Settings.Lengths[0] != "10-30" {
		t.Errorf("unexpected fm payload: %+v", fm)
	}
}

func TestFeedOrderBySortOrderAndMultiReality(t *testing.T) {
	svc := &Service{}
	items := []FeedItem{{
		PoolItem:   PoolItem{ItemKey: "cas", ServerKey: "cas-main-1"},
		Credential: UserCredential{VLESSUUID: testUUID, ServerKey: "cas-main-1"},
	}}

	hy := []HysteriaEndpoint{{
		HysteriaKey: "cas-main-1-hysteria", ServerKey: "cas-main-1", Enabled: true, SortOrder: 10,
		Address: "cas.race-src.com", Port: 443, SNI: "cas.race-src.com",
		Mport: "20000-32000", HopInterval: 30, Remarks: "Hysteria2",
	}}
	xh := []XHTTPEndpoint{{
		XHTTPKey: "cas-main-1-xhttp", ServerKey: "cas-main-1", Enabled: true, SortOrder: 20,
		InboundTag: "vless-xhttp-in", Address: "cas.race-src.com", Path: "/x", Mode: "stream-one",
		ALPN: "h2", FragmentLength: "10-30", FragmentInterval: "5-10", FragmentPackets: "tlshello",
	}}
	re := []RealityEndpoint{
		{
			RealityKey: "cas-main-1-reality", ServerKey: "cas-main-1", Enabled: true, SortOrder: 30,
			InboundTag: "vless-reality-in", Address: "cas.race-src.com", Port: 8443,
			ServerName: "cas.race-src.com", PublicKey: "pub", Fingerprint: "chrome",
			FragmentLength: "20-50", FragmentInterval: "5-10", FragmentPackets: "tlshello",
		},
		{
			RealityKey: "cas-main-1-reality-ff", ServerKey: "cas-main-1", Enabled: true, SortOrder: 40,
			InboundTag: "vless-reality-in", Address: "cas.race-src.com", Port: 8443,
			ServerName: "cas.race-src.com", PublicKey: "pub", Fingerprint: "firefox",
			FragmentLength: "3-10", FragmentInterval: "1-3", FragmentPackets: "tlshello",
		},
	}

	lines, _, defaultFrag := svc.buildGroupedFeedLinesWithEndpointsForClient(items, nil, xh, hy, re, clientFamilyHapp)
	if len(lines) != 4 {
		t.Fatalf("got %d lines, want 4: %v", len(lines), lines)
	}
	if !strings.HasPrefix(lines[0], "hysteria2://") || !strings.Contains(lines[0], "mport=20000-32000") || !strings.Contains(lines[0], "mportHopInt=30") {
		t.Errorf("line 0 must be Hysteria2 with mport: %s", lines[0])
	}
	if !strings.Contains(lines[1], "type=xhttp") {
		t.Errorf("line 1 must be XHTTP: %s", lines[1])
	}
	if !strings.Contains(lines[2], "fp=chrome") || !strings.Contains(lines[3], "fp=firefox") {
		t.Errorf("lines 2..3 must be Reality Chrome then Firefox: %v", lines[2:])
	}
	if defaultFrag.Length != "10-30" {
		t.Errorf("defaultFrag.Length = %q, want 10-30", defaultFrag.Length)
	}
}

func TestWriteSubscriptionHeadersPerClient(t *testing.T) {
	recHapp := httptest.NewRecorder()
	writeSubscriptionHeaders(recHapp, &SubscriptionFeedResult{ClientFamily: clientFamilyHapp})
	if recHapp.Header().Get("no-limit-xhttp-enabled") != "1" {
		t.Error("Happ missing no-limit-xhttp-enabled")
	}
	if recHapp.Header().Get("no-limit-enabled") != "" {
		t.Error("Happ must not set no-limit-enabled alongside no-limit-xhttp-enabled")
	}
	if recHapp.Header().Get("ping-type") != "proxy" || recHapp.Header().Get("subscription-autoconnect-type") != "lowestdelay" {
		t.Error("Happ missing ping/autoconnect headers")
	}

	recIncy := httptest.NewRecorder()
	writeSubscriptionHeaders(recIncy, &SubscriptionFeedResult{
		ClientFamily:    clientFamilyIncy,
		DefaultFragment: FragmentConfig{Length: "10-30", Interval: "5-10", Packets: "tlshello"},
	})
	if recIncy.Header().Get("no-limit-enabled") != "1" || recIncy.Header().Get("fragmentation-enable") != "1" ||
		recIncy.Header().Get("fragmentation-packets") != "tlshello" {
		t.Errorf("Incy headers mismatch: %v", recIncy.Header())
	}

	recV2 := httptest.NewRecorder()
	writeSubscriptionHeaders(recV2, &SubscriptionFeedResult{ClientFamily: clientFamilyV2RayTun})
	if recV2.Header().Get("no-limit-xhttp-enabled") != "" || recV2.Header().Get("fragmentation-enable") != "" {
		t.Error("v2RayTun should not receive Happ/Incy-only headers")
	}
}

func TestValidateHysteriaMport(t *testing.T) {
	for _, valid := range []string{"", "20000-32000", "443,20000-32000", "1-65535"} {
		if err := validateHysteriaMport(valid); err != nil {
			t.Errorf("valid mport %q rejected: %v", valid, err)
		}
	}
	for _, bad := range []string{"abc", "32000-20000", "0-100", "20000-", ",443", "70000"} {
		if err := validateHysteriaMport(bad); err == nil {
			t.Errorf("invalid mport %q accepted", bad)
		}
	}
}
