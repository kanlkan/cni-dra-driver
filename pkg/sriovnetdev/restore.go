package sriovnetdev

import (
	"context"
	"fmt"

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
)

// RestoreAllocatedDevicesFromClaims inspects existing ResourceClaims and marks
// devices allocated for this driver on the given node, so that bandwidth guards
// remain stable across driver restarts.
func RestoreAllocatedDevicesFromClaims(ctx context.Context, client kubernetes.Interface, driverName, nodeName string) error {
	if client == nil {
		return fmt.Errorf("kubernetes client is nil")
	}

	claims, err := client.ResourceV1().ResourceClaims("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list ResourceClaims: %w", err)
	}

	var restored int
	var restoreNames []string
	for _, claim := range claims.Items {
		if claim.Status.Allocation == nil {
			continue
		}
		for _, res := range claim.Status.Allocation.Devices.Results {
			if res.Driver != driverName {
				continue
			}
			// If pool matches the node (how pools are named in this driver),
			// consider it allocated on this node.
			if nodeName != "" && res.Pool != nodeName {
				continue
			}
			if res.Device == "" {
				continue
			}
			key := resolveDeviceKey(res.Device)
			if key == "" {
				// Try from cached devices populated from ResourceSlices.
				cachedDevicesMu.RLock()
				for _, dev := range cachedDevices {
					if dev.Name == res.Device {
						key = deviceKeyFromResourceDevice(dev)
						restoreNames = append(restoreNames, dev.Name)
						break
					}
				}
				cachedDevicesMu.RUnlock()
			}

			MarkAllocatedDevice(key)
			restored++
		}
	}

	klog.Info("restored allocated devices from existing ResourceClaims: ",
		"count=", restored,
		", names=", restoreNames)
	return nil
}

// RestoreDevicesFromSlices rebuilds cached devices and bandwidth guards
// from existing ResourceSlices for the given driver and node.
func RestoreDevicesFromSlices(ctx context.Context, client kubernetes.Interface, driverName, nodeName string) error {
	if client == nil {
		return fmt.Errorf("kubernetes client is nil")
	}

	fieldSelector := fmt.Sprintf("%s=%s", resourcev1.ResourceSliceSelectorDriver, driverName)
	if nodeName != "" {
		fieldSelector = fmt.Sprintf("%s,%s=%s", fieldSelector, resourcev1.ResourceSliceSelectorNodeName, nodeName)
	}

	slices, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{
		FieldSelector: fieldSelector,
	})
	if err != nil {
		return fmt.Errorf("list ResourceSlices: %w", err)
	}

	var restoredDevices int
	var restoredNames []string

	for _, slice := range slices.Items {
		for _, dev := range slice.Spec.Devices {
			cacheDevice(dev)
			restoreBandwidthGuard(dev)
			restoredDevices++
			restoredNames = append(restoredNames, dev.Name)
		}
	}

	klog.Info("restored devices from ResourceSlices :",
		"device counts=", restoredDevices,
		", names=", restoredNames)
	return nil
}

func restoreBandwidthGuard(device resourcev1.Device) {
	key := deviceKeyFromResourceDevice(device)
	if key == "" {
		return
	}

	var bandwidthValue *resourcev1.Counter
	for _, cc := range device.ConsumesCounters {
		for name, counter := range cc.Counters {
			if name == "bandwidth" {
				c := counter
				bandwidthValue = &c
				break
			}
		}
		if bandwidthValue != nil {
			break
		}
	}
	if bandwidthValue == nil {
		return
	}

	vfBandwidthMu.Lock()
	vfBandwidthByDevice[key] = bandwidthValue.Value.Value()
	vfBandwidthMu.Unlock()
}
