package cni

import (
	"encoding/json"
	"fmt"
)

const sriovPluginType = "sriov"

// containsSriovPlugin returns true when the provided CNI configuration contains a sriov plugin.
func containsSriovPlugin(raw []byte) (bool, error) {
	if len(raw) == 0 {
		return false, nil
	}

	conf := map[string]any{}
	if err := json.Unmarshal(raw, &conf); err != nil {
		return false, fmt.Errorf("failed to unmarshal CNI config: %w", err)
	}

	return configMapContainsSriov(conf), nil
}

// injectSriovDeviceID injects the provided deviceID into each sriov plugin in the given CNI configuration.
// The updated configuration bytes are returned.
func injectSriovDeviceID(raw []byte, deviceID string) ([]byte, error) {
	if deviceID == "" {
		return nil, fmt.Errorf("deviceID must not be empty")
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("CNI configuration is empty")
	}

	conf := map[string]any{}
	if err := json.Unmarshal(raw, &conf); err != nil {
		return nil, fmt.Errorf("failed to unmarshal CNI config: %w", err)
	}

	updated := false

	if plugins, ok := conf["plugins"]; ok {
		list, ok := plugins.([]any)
		if !ok {
			return nil, fmt.Errorf("invalid CNI plugins configuration: expected array")
		}
		for i, pluginEntry := range list {
			plugin, ok := pluginEntry.(map[string]any)
			if !ok {
				continue
			}
			if pluginType, _ := plugin["type"].(string); pluginType == sriovPluginType {
				plugin["deviceID"] = deviceID
				list[i] = plugin
				updated = true
			}
		}
		conf["plugins"] = list
	} else if pluginType, _ := conf["type"].(string); pluginType == sriovPluginType {
		conf["deviceID"] = deviceID
		updated = true
	}

	if !updated {
		return raw, fmt.Errorf("sriov plugin not found in CNI config")
	}

	updatedBytes, err := json.Marshal(conf)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal updated CNI config: %w", err)
	}

	return updatedBytes, nil
}

func configMapContainsSriov(conf map[string]any) bool {
	if plugins, ok := conf["plugins"]; ok {
		list, ok := plugins.([]any)
		if ok {
			for _, pluginEntry := range list {
				plugin, ok := pluginEntry.(map[string]any)
				if !ok {
					continue
				}
				if pluginType, _ := plugin["type"].(string); pluginType == sriovPluginType {
					return true
				}
			}
		}
	}

	if pluginType, _ := conf["type"].(string); pluginType == sriovPluginType {
		return true
	}

	return false
}

// SetSriovPCIResolverForTest allows tests to inject a custom SR-IOV PCI resolver and returns a restore function.
func SetSriovPCIResolverForTest(resolver func(pool, device string) (string, error)) func() {
	original := defaultPCIResolver
	defaultPCIResolver = pciResolverFunc(resolver)
	return func() {
		defaultPCIResolver = original
	}
}
