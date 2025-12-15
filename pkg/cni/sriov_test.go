package cni

import (
	"encoding/json"
	"testing"
)

func TestContainsSriovPlugin(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		config string
		want   bool
	}{
		{
			name: "conf list with sriov plugin",
			config: `{
				"cniVersion": "1.0.0",
				"name": "net0",
				"plugins": [
					{"type": "sriov"},
					{"type": "static"}
				]
			}`,
			want: true,
		},
		{
			name: "single plugin sriov config",
			config: `{
				"cniVersion": "1.0.0",
				"name": "net0",
				"type": "sriov"
			}`,
			want: true,
		},
		{
			name: "no sriov plugin present",
			config: `{
				"cniVersion": "1.0.0",
				"name": "net0",
				"plugins": [
					{"type": "macvlan"}
				]
			}`,
			want: false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			got, err := containsSriovPlugin([]byte(tt.config))
			if err != nil {
				t.Fatalf("containsSriovPlugin returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("containsSriovPlugin() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestInjectSriovDeviceID(t *testing.T) {
	t.Parallel()

	raw := []byte(`{
		"cniVersion": "1.0.0",
		"name": "net0",
		"plugins": [
			{"type": "sriov", "ipam": {"type": "static"}}
		]
	}`)

	deviceID := "0000:3b:00.4"
	updated, err := injectSriovDeviceID(raw, deviceID)
	if err != nil {
		t.Fatalf("injectSriovDeviceID returned error: %v", err)
	}

	conf := map[string]any{}
	if err := json.Unmarshal(updated, &conf); err != nil {
		t.Fatalf("failed to unmarshal updated config: %v", err)
	}

	plugins, ok := conf["plugins"].([]any)
	if !ok || len(plugins) == 0 {
		t.Fatalf("plugins not found in config")
	}

	plugin, ok := plugins[0].(map[string]any)
	if !ok {
		t.Fatalf("unexpected plugin type: %T", plugins[0])
	}

	if got, ok := plugin["deviceID"].(string); !ok || got != deviceID {
		t.Fatalf("deviceID not injected, got %v", plugin["deviceID"])
	}
}
