/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package cni provides integration between ResourceClaims and the (CNI) specification.
// It implements the logic required to attach and detach network interfaces
// for Pods based on ResourceClaims.
package cni

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/containernetworking/cni/libcni"
	cnitypes "github.com/containernetworking/cni/pkg/types"
	"github.com/vishvananda/netlink"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cni-dra-driver/apis/v1alpha1"
	"sigs.k8s.io/cni-dra-driver/pkg/sriovnetdev"
)

// Runtime represents a CNI (Container Network Interface) runtime environment
// that manages the lifecycle of network attachments for Pods via ResourceClaims.
type Runtime struct {
	CNIConfig   libcni.CNI
	DriverName  string
	pciResolver PCIResolver
}

// PCIResolver resolves the PCI address for a given device and pool.
type PCIResolver interface {
	Resolve(pool, device string) (string, error)
}

type pciResolverFunc func(pool, device string) (string, error)

func (f pciResolverFunc) Resolve(pool, device string) (string, error) {
	return f(pool, device)
}

var defaultPCIResolver PCIResolver = pciResolverFunc(sriovnetdev.PCIAddressForDevice)

// New creates and returns a new CNI Runtime instance.
func New(
	driverName string,
	chrootDir string,
	cniPath []string,
	cniCacheDir string,
) *Runtime {
	exec := &RawExec{
		Stderr:    os.Stderr,
		ChrootDir: chrootDir,
	}

	rntm := &Runtime{
		CNIConfig:   libcni.NewCNIConfigWithCacheDir(cniPath, cniCacheDir, exec),
		DriverName:  driverName,
		pciResolver: defaultPCIResolver,
	}

	return rntm
}

// AttachNetworks attaches network interfaces to a pod based on the provided ResourceClaim.
// It processes the ResourceClaim's device allocation status, extracts CNI configuration for each device,
// and invokes the CNI ADD operation for each relevant device. The results of the CNI operations are used
// to update the ResourceClaim's status with allocated device information.
// If a request fails, an error is returned together with the previous successful device status up to date.
// If the status of a device is already set, CNI ADD will be skipped and the existing status will be preserved.
func (rntm *Runtime) AttachNetworks(
	ctx context.Context,
	podSandBoxID string,
	podUID string,
	podName string,
	podNamespace string,
	podNetworkNamespace string,
	claim *resourcev1.ResourceClaim,
) (*resourcev1.ResourceClaim, error) {
	if claim == nil || claim.Status.Allocation == nil { // todo: should we cleanup the status if allocation is nil?
		return claim, nil
	}

	if rntm.pciResolver == nil {
		rntm.pciResolver = defaultPCIResolver
	}

	requestConfig := map[string]*v1alpha1.CNIConfig{}
	for _, config := range claim.Status.Allocation.Devices.Config {
		if config.Opaque == nil || config.Opaque.Driver != rntm.DriverName {
			continue
		}

		for _, request := range config.Requests {
			if _, exists := requestConfig[request]; exists {
				continue // Multiple Config for a single request is not supported.
			}

			cniConfig := &v1alpha1.CNIConfig{}
			err := json.Unmarshal(config.Opaque.Parameters.Raw, cniConfig)
			if err != nil { // Not a CNI Config
				continue
			}

			requestConfig[request] = cniConfig
		}
	}

	assignedIfNames := map[string]struct{}{}
	defaultIfNameCounter := 0

	for _, result := range claim.Status.Allocation.Devices.Results {
		if result.Driver != rntm.DriverName {
			continue
		}

		// Mark this device as allocated so discovery will guard its bandwidth.
		sriovnetdev.MarkAllocatedDevice(result.Device)

		cniConfig, exists := requestConfig[result.Request]
		if !exists {
			return claim, fmt.Errorf("failed to find the cni config for request %q in claim %q", result.Request, claim.Name)
		}

		needsSriovDeviceID, err := containsSriovPlugin(cniConfig.Config.Raw)
		if err != nil {
			return claim, fmt.Errorf("failed to inspect CNI config for request %q: %w", result.Request, err)
		}

		if needsSriovDeviceID {
			deviceID, err := rntm.pciResolver.Resolve(result.Pool, result.Device)
			if err != nil {
				return claim, fmt.Errorf("failed to resolve SR-IOV PCI address for device %q in pool %q: %w", result.Device, result.Pool, err)
			}

			updatedConfig, err := injectSriovDeviceID(cniConfig.Config.Raw, deviceID)
			if err != nil {
				return claim, fmt.Errorf("failed to inject SR-IOV deviceID for request %q: %w", result.Request, err)
			}

			cniConfig.Config.Raw = updatedConfig
		}

		if cniConfig.IfName == "" {
			if isValidInterfaceName(result.Device) {
				if _, exists := assignedIfNames[result.Device]; !exists {
					cniConfig.IfName = result.Device
					assignedIfNames[result.Device] = struct{}{}
				}
			}
			if cniConfig.IfName == "" {
				cniConfig.IfName = generateInterfaceName(result.Request, &defaultIfNameCounter, assignedIfNames)
			}
		} else {
			assignedIfNames[cniConfig.IfName] = struct{}{}
		}

		cniResult, err := rntm.add(
			ctx,
			podSandBoxID,
			podUID,
			podName,
			podNamespace,
			podNetworkNamespace,
			cniConfig,
		)
		if err != nil {
			return claim, err
		}

		allocatedDeviceStatus, err := buildAllocatedDeviceStatus(&result, cniResult)
		if err != nil {
			return claim, err
		}

		addAllocatedDeviceStatusToResourceClaimStatus(claim, *allocatedDeviceStatus)
	}

	return claim, nil
}

func (rntm *Runtime) add(
	ctx context.Context,
	podSandBoxID string,
	podUID string,
	podName string,
	podNamespace string,
	podNetworkNamespace string,
	cniConfig *v1alpha1.CNIConfig,
) (cnitypes.Result, error) {
	rt := &libcni.RuntimeConf{
		ContainerID: podSandBoxID,
		NetNS:       podNetworkNamespace,
		IfName:      cniConfig.IfName,
		Args: [][2]string{
			{"IgnoreUnknown", "true"},
			{"K8S_POD_NAMESPACE", podNamespace},
			{"K8S_POD_NAME", podName},
			{"K8S_POD_INFRA_CONTAINER_ID", podSandBoxID},
			{"K8S_POD_UID", podUID},
		},
	}

	confList, err := libcni.ConfListFromBytes(cniConfig.Config.Raw)
	if err != nil {
		return nil, fmt.Errorf("failed to ConfListFromBytes: %v", err)
	}

	result, err := rntm.CNIConfig.AddNetworkList(ctx, confList, rt)
	if err != nil {
		return nil, fmt.Errorf("failed to AddNetwork: %v", err)
	}

	return result, nil
}

func (rntm *Runtime) del(
	ctx context.Context,
	podSandBoxID string,
	podUID string,
	podName string,
	podNamespace string,
	podNetworkNamespace string,
	cniConfig *v1alpha1.CNIConfig,
) error {
	rt := &libcni.RuntimeConf{
		ContainerID: podSandBoxID,
		NetNS:       podNetworkNamespace,
		IfName:      cniConfig.IfName,
		Args: [][2]string{
			{"IgnoreUnknown", "true"},
			{"K8S_POD_NAMESPACE", podNamespace},
			{"K8S_POD_NAME", podName},
			{"K8S_POD_INFRA_CONTAINER_ID", podSandBoxID},
			{"K8S_POD_UID", podUID},
		},
	}

	confList, err := libcni.ConfListFromBytes(cniConfig.Config.Raw)
	if err != nil {
		return fmt.Errorf("failed to ConfListFromBytes: %v", err)
	}

	if err := rntm.CNIConfig.DelNetworkList(ctx, confList, rt); err != nil {
		return fmt.Errorf("failed to DelNetwork: %v", err)
	}

	return nil
}

// SetPCIResolver overrides the PCI resolver used by the runtime.
func (rntm *Runtime) SetPCIResolver(resolver PCIResolver) {
	rntm.pciResolver = resolver
}

// DetachNetworks detaches all network interfaces associated with a given pod.
// It is typically called during pod teardown to clean up network resources.
func (rntm *Runtime) DetachNetworks(
	ctx context.Context,
	podSandBoxID string,
	podUID string,
	podName string,
	podNamespace string,
	podNetworkNamespace string,
	claim *resourcev1.ResourceClaim,
) error {
	logger := klog.FromContext(ctx)
	logger.Info("Runtime.DetachNetworks", "podSandBoxID", podSandBoxID, "podUID", podUID, "podName", podName, "podNamespace", podNamespace, "podNetworkNamespace", podNetworkNamespace)

	if claim == nil || claim.Status.Allocation == nil {
		return nil
	}

	if rntm.pciResolver == nil {
		rntm.pciResolver = defaultPCIResolver
	}

	requestConfig := map[string]*v1alpha1.CNIConfig{}
	for _, config := range claim.Status.Allocation.Devices.Config {
		if config.Opaque == nil || config.Opaque.Driver != rntm.DriverName {
			continue
		}

		for _, request := range config.Requests {
			if _, exists := requestConfig[request]; exists {
				continue
			}

			cniConfig := &v1alpha1.CNIConfig{}
			if err := json.Unmarshal(config.Opaque.Parameters.Raw, cniConfig); err != nil {
				continue
			}

			requestConfig[request] = cniConfig
		}
	}

	assignedIfNames := map[string]struct{}{}
	defaultIfNameCounter := 0
	var detachErr error

	for _, result := range claim.Status.Allocation.Devices.Results {
		if result.Driver != rntm.DriverName {
			continue
		}

		cniConfig, exists := requestConfig[result.Request]
		if !exists {
			detachErr = errors.Join(detachErr, fmt.Errorf("detach: missing CNI config for request %q in claim %q", result.Request, claim.Name))
			continue
		}

		needsSriovDeviceID, err := containsSriovPlugin(cniConfig.Config.Raw)
		if err != nil {
			detachErr = errors.Join(detachErr, fmt.Errorf("detach: failed to inspect CNI config for request %q: %w", result.Request, err))
			continue
		}

		var devicePCI string
		if needsSriovDeviceID {
			pciAddr, err := rntm.pciResolver.Resolve(result.Pool, result.Device)
			if err != nil {
				detachErr = errors.Join(detachErr, fmt.Errorf("detach: failed to resolve PCI address for device %q in pool %q: %w", result.Device, result.Pool, err))
				continue
			}

			updatedConfig, err := injectSriovDeviceID(cniConfig.Config.Raw, pciAddr)
			if err != nil {
				detachErr = errors.Join(detachErr, fmt.Errorf("detach: failed to inject deviceID for request %q: %w", result.Request, err))
				continue
			}

			cniConfig.Config.Raw = updatedConfig
			devicePCI = pciAddr
		}

		if cniConfig.IfName == "" {
			if ifName := findInterfaceNameForResult(claim, &result); ifName != "" {
				cniConfig.IfName = ifName
			}
		}

		if cniConfig.IfName == "" {
			if isValidInterfaceName(result.Device) {
				if _, exists := assignedIfNames[result.Device]; !exists {
					cniConfig.IfName = result.Device
				}
			}
		}

		if cniConfig.IfName == "" {
			cniConfig.IfName = generateInterfaceName(result.Request, &defaultIfNameCounter, assignedIfNames)
		} else {
			assignedIfNames[cniConfig.IfName] = struct{}{}
		}

		if err := rntm.del(ctx, podSandBoxID, podUID, podName, podNamespace, podNetworkNamespace, cniConfig); err != nil {
			detachErr = errors.Join(detachErr, fmt.Errorf("detach: failed CNI DEL for request %q: %w", result.Request, err))
			continue
		}

		if needsSriovDeviceID && devicePCI != "" {
			if err := rntm.restoreHostInterfaceName(devicePCI, result.Device); err != nil {
				logger.Error(err, "failed to restore VF interface name", "device", result.Device, "pool", result.Pool)
			}
		}
	}

	return detachErr
}

const maxInterfaceNameLength = 15

func isValidInterfaceName(name string) bool {
	if name == "" {
		return false
	}
	if len(name) > maxInterfaceNameLength {
		return false
	}
	for _, r := range name {
		if r > 127 {
			return false
		}
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '-' || r == '_':
		default:
			return false
		}
	}
	return true
}

func generateInterfaceName(request string, counter *int, used map[string]struct{}) string {
	base := sanitizeInterfaceName(request)
	if base == "" {
		base = fmt.Sprintf("net%d", *counter)
		*counter++
	}
	if len(base) > maxInterfaceNameLength {
		base = base[:maxInterfaceNameLength]
	}

	name := base
	suffix := 0
	for {
		if _, exists := used[name]; !exists {
			used[name] = struct{}{}
			return name
		}
		suffix++
		suffixStr := strconv.Itoa(suffix)
		trimmedBase := base
		if len(trimmedBase)+len(suffixStr) > maxInterfaceNameLength {
			if len(suffixStr) >= maxInterfaceNameLength {
				trimmedBase = ""
			} else {
				trimmedBase = base[:maxInterfaceNameLength-len(suffixStr)]
			}
			if trimmedBase == "" {
				trimmedBase = "net"
			}
		}
		name = trimmedBase + suffixStr
	}
}

func sanitizeInterfaceName(name string) string {
	if name == "" {
		return ""
	}
	name = strings.ToLower(name)
	var builder strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
			builder.WriteRune(r)
		case r >= '0' && r <= '9':
			builder.WriteRune(r)
		case r == '-' || r == '_':
			builder.WriteRune(r)
		default:
			builder.WriteRune('-')
		}
	}
	return strings.Trim(builder.String(), "-")
}

func findInterfaceNameForResult(claim *resourcev1.ResourceClaim, result *resourcev1.DeviceRequestAllocationResult) string {
	if claim == nil {
		return ""
	}

	for _, device := range claim.Status.Devices {
		if device.Driver != result.Driver {
			continue
		}
		if device.Pool != result.Pool || device.Device != result.Device {
			continue
		}
		if device.NetworkData != nil {
			return device.NetworkData.InterfaceName
		}
	}

	return ""
}

const (
	pciInterfaceProbeInterval = 200 * time.Millisecond
	pciInterfaceProbeTimeout  = 3 * time.Second
)

func (rntm *Runtime) restoreHostInterfaceName(pciAddr string, desiredName string) error {
	if pciAddr == "" || desiredName == "" {
		return fmt.Errorf("restore interface: missing PCI address or desired name")
	}

	currentName, err := waitForInterfaceByPCI(pciAddr, pciInterfaceProbeTimeout)
	if err != nil {
		return err
	}

	if currentName == desiredName {
		return nil
	}

	link, err := netlink.LinkByName(currentName)
	if err != nil {
		return fmt.Errorf("restore interface: link lookup failed for %q: %w", currentName, err)
	}

	if _, err := netlink.LinkByName(desiredName); err == nil {
		return fmt.Errorf("restore interface: target name %q already exists", desiredName)
	}

	if err := netlink.LinkSetName(link, desiredName); err != nil {
		return fmt.Errorf("restore interface: rename %q -> %q failed: %w", currentName, desiredName, err)
	}

	return nil
}

func waitForInterfaceByPCI(pciAddr string, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		names, err := interfaceNamesByPCI(pciAddr)
		if err == nil && len(names) > 0 {
			return names[0], nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			if lastErr == nil {
				lastErr = fmt.Errorf("no interface names found for PCI %s", pciAddr)
			}
			return "", fmt.Errorf("restore interface: %w", lastErr)
		}
		time.Sleep(pciInterfaceProbeInterval)
	}
}

func interfaceNamesByPCI(pciAddr string) ([]string, error) {
	netDir := filepath.Join("/sys/bus/pci/devices", pciAddr, "net")
	entries, err := os.ReadDir(netDir)
	if err != nil {
		return nil, fmt.Errorf("read PCI net directory %q: %w", netDir, err)
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if name != "" {
			names = append(names, name)
		}
	}

	if len(names) == 0 {
		return nil, fmt.Errorf("no network interfaces found in %q", netDir)
	}

	sort.Strings(names)
	return names, nil
}
