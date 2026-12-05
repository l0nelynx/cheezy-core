package adapter

import "testing"

func TestParseVlessSingMuxTakesPrecedenceOverXrayMux(t *testing.T) {
	mapping := map[string]any{
		"name": "test", "type": "vless", "server": "127.0.0.1", "port": 443,
		"uuid":     "00000000-0000-0000-0000-000000000001",
		"xray-mux": map[string]any{"enabled": true, "concurrency": -1},
		"smux":     map[string]any{"enabled": true, "protocol": "h2mux"},
	}

	proxy, err := ParseProxy(mapping)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	if !proxy.ProxyInfo().SMUX {
		t.Fatal("expected the sing-mux wrapper")
	}

	mapping["smux"] = map[string]any{"enabled": false}
	if _, err := ParseProxy(mapping); err == nil {
		t.Fatal("expected invalid Xray Mux concurrency to be rejected with smux disabled")
	}
}
