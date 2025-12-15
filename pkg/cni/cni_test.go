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

package cni_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/containernetworking/cni/libcni"
	"github.com/containernetworking/cni/pkg/types"
	cni100 "github.com/containernetworking/cni/pkg/types/100"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apimachinerytypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/cni-dra-driver/apis/v1alpha1"
	"sigs.k8s.io/cni-dra-driver/pkg/cni"
)

const (
	driverName = "driver-name"
)

func TestRuntime_AttachNetworks(t *testing.T) {
	type fields struct {
		CNIConfig  libcni.CNI
		DriverName string
	}
	type args struct {
		ctx                 context.Context
		podSandBoxID        string
		podUID              string
		podName             string
		podNamespace        string
		podNetworkNamespace string
		claim               *resourcev1.ResourceClaim
	}
	tests := []struct {
		name    string
		fields  fields
		args    args
		want    *resourcev1.ResourceClaim
		wantErr bool
	}{
		{
			name: "nil claim",
			args: args{
				ctx:                 context.Background(),
				podSandBoxID:        "pod-sandbox-id",
				podUID:              "pod-uid",
				podName:             "pod-name",
				podNamespace:        "pod-namespace",
				podNetworkNamespace: "pod-network-namespace",
				claim:               nil,
			},
			want:    nil,
			wantErr: false,
		},
		{
			name:   "valid claim single device",
			fields: fields{DriverName: driverName, CNIConfig: newMockLibCNIConfig()},
			args: args{
				ctx:          context.Background(),
				podSandBoxID: "pod-id", podUID: "pod-uid", podName: "pod-name", podNamespace: "pod-namespace", podNetworkNamespace: "pod-net-ns",
				claim: newResourceClaim(
					[]resourcev1.DeviceRequestAllocationResult{
						{Request: requestStatusList[0].Request, Driver: requestStatusList[0].Driver, Pool: requestStatusList[0].Pool, Device: requestStatusList[0].Device, ShareID: requestStatusList[0].ShareID},
					},
					[]resourcev1.DeviceAllocationConfiguration{
						{Requests: []string{requestStatusList[0].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[0].getRequestStatus(),
						}}},
					},
					[]resourcev1.AllocatedDeviceStatus{},
				),
			},
			want: newResourceClaim(
				[]resourcev1.DeviceRequestAllocationResult{
					{Request: requestStatusList[0].Request, Driver: requestStatusList[0].Driver, Pool: requestStatusList[0].Pool, Device: requestStatusList[0].Device, ShareID: requestStatusList[0].ShareID},
				},
				[]resourcev1.DeviceAllocationConfiguration{
					{Requests: []string{requestStatusList[0].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[0].getRequestStatus(),
					}}},
				},
				[]resourcev1.AllocatedDeviceStatus{
					{Driver: requestStatusList[0].Driver, Pool: requestStatusList[0].Pool, Device: requestStatusList[0].Device, ShareID: nil, Data: &requestStatusList[0].allocatedDeviceStatusData, NetworkData: requestStatusList[0].networkData},
				},
			),
			wantErr: false,
		},
		{
			name:   "valid claim two devices",
			fields: fields{DriverName: driverName, CNIConfig: newMockLibCNIConfig()},
			args: args{
				ctx:          context.Background(),
				podSandBoxID: "pod-id", podUID: "pod-uid", podName: "pod-name", podNamespace: "pod-namespace", podNetworkNamespace: "pod-net-ns",
				claim: newResourceClaim(
					[]resourcev1.DeviceRequestAllocationResult{
						{Request: requestStatusList[0].Request, Driver: requestStatusList[0].Driver, Pool: requestStatusList[0].Pool, Device: requestStatusList[0].Device, ShareID: requestStatusList[0].ShareID},
						{Request: requestStatusList[1].Request, Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: requestStatusList[1].ShareID},
					},
					[]resourcev1.DeviceAllocationConfiguration{
						{Requests: []string{requestStatusList[0].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[0].getRequestStatus(),
						}}},
						{Requests: []string{requestStatusList[1].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[1].getRequestStatus(),
						}}},
					},
					[]resourcev1.AllocatedDeviceStatus{},
				),
			},
			want: newResourceClaim(
				[]resourcev1.DeviceRequestAllocationResult{
					{Request: requestStatusList[0].Request, Driver: requestStatusList[0].Driver, Pool: requestStatusList[0].Pool, Device: requestStatusList[0].Device, ShareID: requestStatusList[0].ShareID},
					{Request: requestStatusList[1].Request, Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: requestStatusList[1].ShareID},
				},
				[]resourcev1.DeviceAllocationConfiguration{
					{Requests: []string{requestStatusList[0].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[0].getRequestStatus(),
					}}},
					{Requests: []string{requestStatusList[1].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[1].getRequestStatus(),
					}}},
				},
				[]resourcev1.AllocatedDeviceStatus{
					{Driver: requestStatusList[0].Driver, Pool: requestStatusList[0].Pool, Device: requestStatusList[0].Device, ShareID: nil, Data: &requestStatusList[0].allocatedDeviceStatusData, NetworkData: requestStatusList[0].networkData},
					{Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: nil, Data: &requestStatusList[1].allocatedDeviceStatusData, NetworkData: requestStatusList[1].networkData},
				},
			),
			wantErr: false,
		},
		{
			name:   "valid claim two devices with error during first add",
			fields: fields{DriverName: driverName, CNIConfig: newMockLibCNIConfig()},
			args: args{
				ctx:          context.Background(),
				podSandBoxID: "pod-id", podUID: "pod-uid", podName: "pod-name", podNamespace: "pod-namespace", podNetworkNamespace: "pod-net-ns",
				claim: newResourceClaim(
					[]resourcev1.DeviceRequestAllocationResult{
						{Request: requestStatusList[2].Request, Driver: requestStatusList[2].Driver, Pool: requestStatusList[2].Pool, Device: requestStatusList[2].Device, ShareID: requestStatusList[2].ShareID},
						{Request: requestStatusList[1].Request, Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: requestStatusList[1].ShareID},
					},
					[]resourcev1.DeviceAllocationConfiguration{
						{Requests: []string{requestStatusList[2].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[2].getRequestStatus(),
						}}},
						{Requests: []string{requestStatusList[1].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[1].getRequestStatus(),
						}}},
					},
					[]resourcev1.AllocatedDeviceStatus{},
				),
			},
			want: newResourceClaim(
				[]resourcev1.DeviceRequestAllocationResult{
					{Request: requestStatusList[2].Request, Driver: requestStatusList[2].Driver, Pool: requestStatusList[2].Pool, Device: requestStatusList[2].Device, ShareID: requestStatusList[2].ShareID},
					{Request: requestStatusList[1].Request, Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: requestStatusList[1].ShareID},
				},
				[]resourcev1.DeviceAllocationConfiguration{
					{Requests: []string{requestStatusList[2].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[2].getRequestStatus(),
					}}},
					{Requests: []string{requestStatusList[1].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[1].getRequestStatus(),
					}}},
				},
				[]resourcev1.AllocatedDeviceStatus{},
			),
			wantErr: true,
		},
		{
			name:   "valid claim two devices with error during second add",
			fields: fields{DriverName: driverName, CNIConfig: newMockLibCNIConfig()},
			args: args{
				ctx:          context.Background(),
				podSandBoxID: "pod-id", podUID: "pod-uid", podName: "pod-name", podNamespace: "pod-namespace", podNetworkNamespace: "pod-net-ns",
				claim: newResourceClaim(
					[]resourcev1.DeviceRequestAllocationResult{
						{Request: requestStatusList[1].Request, Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: requestStatusList[1].ShareID},
						{Request: requestStatusList[2].Request, Driver: requestStatusList[2].Driver, Pool: requestStatusList[2].Pool, Device: requestStatusList[2].Device, ShareID: requestStatusList[2].ShareID},
					},
					[]resourcev1.DeviceAllocationConfiguration{
						{Requests: []string{requestStatusList[1].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[1].getRequestStatus(),
						}}},
						{Requests: []string{requestStatusList[2].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
							Driver: driverName, Parameters: requestStatusList[2].getRequestStatus(),
						}}},
					},
					[]resourcev1.AllocatedDeviceStatus{},
				),
			},
			want: newResourceClaim(
				[]resourcev1.DeviceRequestAllocationResult{
					{Request: requestStatusList[1].Request, Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: requestStatusList[1].ShareID},
					{Request: requestStatusList[2].Request, Driver: requestStatusList[2].Driver, Pool: requestStatusList[2].Pool, Device: requestStatusList[2].Device, ShareID: requestStatusList[2].ShareID},
				},
				[]resourcev1.DeviceAllocationConfiguration{
					{Requests: []string{requestStatusList[1].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[1].getRequestStatus(),
					}}},
					{Requests: []string{requestStatusList[2].Request}, DeviceConfiguration: resourcev1.DeviceConfiguration{Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver: driverName, Parameters: requestStatusList[2].getRequestStatus(),
					}}},
				},
				[]resourcev1.AllocatedDeviceStatus{
					{Driver: requestStatusList[1].Driver, Pool: requestStatusList[1].Pool, Device: requestStatusList[1].Device, ShareID: nil, Data: &requestStatusList[1].allocatedDeviceStatusData, NetworkData: requestStatusList[1].networkData},
				},
			),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rntm := &cni.Runtime{
				CNIConfig:  tt.fields.CNIConfig,
				DriverName: tt.fields.DriverName,
			}
			got, err := rntm.AttachNetworks(tt.args.ctx, tt.args.podSandBoxID, tt.args.podUID, tt.args.podName, tt.args.podNamespace, tt.args.podNetworkNamespace, tt.args.claim)
			if (err != nil) != tt.wantErr {
				t.Errorf("Runtime.AttachNetworks() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Runtime.AttachNetworks() = %v, want %v", got, tt.want)
			}
		})
	}
}

type requestStatus struct {
	Request                   string
	Driver                    string
	Pool                      string
	Device                    string
	ShareID                   *apimachinerytypes.UID
	cniConfig                 *v1alpha1.CNIConfig
	allocatedDeviceStatusData runtime.RawExtension
	networkData               *resourcev1.NetworkDeviceData
	generateErrorOnAdd        bool
	expectedIfName            string
}

func (rs *requestStatus) getRequestStatus() runtime.RawExtension {
	resultBytes, _ := json.Marshal(rs.cniConfig)
	return runtime.RawExtension{Raw: resultBytes}
}

var requestStatusList = []*requestStatus{
	{
		Request: "request-1", Driver: driverName, Pool: "pool-name", Device: "device-1", ShareID: nil,
		cniConfig: &v1alpha1.CNIConfig{
			IfName: "net0",
			Config: runtime.RawExtension{Raw: []byte(`{"cniVersion":"1.0.0","name":"macvlan-eth0","plugins":[{"type":"macvlan","master":"eth0","mode":"bridge","ipam":{"type":"host-local","ranges":[[{"subnet":"10.10.1.0/24"}]]}}]}`)},
		},
		allocatedDeviceStatusData: runtime.RawExtension{Raw: []byte(`{"cniVersion":"1.0.0","interfaces":[{"mac":"b2:af:6a:f9:12:30","name":"net1","sandbox":"4"}],"ips":[{"address":"10.10.1.2/24","gateway":"10.10.1.1","interface":0}]}`)},
		networkData:               &resourcev1.NetworkDeviceData{InterfaceName: "net1", IPs: []string{"10.10.1.2/24"}, HardwareAddress: "b2:af:6a:f9:12:30"},
	},
	{
		Request: "request-2", Driver: driverName, Pool: "pool-name", Device: "device-2", ShareID: nil,
		cniConfig: &v1alpha1.CNIConfig{
			IfName: "net1",
			Config: runtime.RawExtension{Raw: []byte(`{"cniVersion":"1.0.0","name":"macvlan-eth0","plugins":[{"type":"macvlan","master":"eth0","mode":"bridge","ipam":{"type":"host-local","ranges":[[{"subnet":"10.11.1.0/24"}]]}}]}`)},
		},
		allocatedDeviceStatusData: runtime.RawExtension{Raw: []byte(`{"cniVersion":"1.0.0","interfaces":[{"mac":"b2:af:6a:f9:12:31","name":"net1","sandbox":"4"}],"ips":[{"address":"10.11.1.2/24","gateway":"10.11.1.1","interface":0}]}`)},
		networkData:               &resourcev1.NetworkDeviceData{InterfaceName: "net1", IPs: []string{"10.11.1.2/24"}, HardwareAddress: "b2:af:6a:f9:12:31"},
	},
	{
		Request: "request-3", Driver: driverName, Pool: "pool-name", Device: "device-3", ShareID: nil,
		cniConfig: &v1alpha1.CNIConfig{
			IfName: "net2",
			Config: runtime.RawExtension{Raw: []byte(`{"cniVersion":"1.0.0","name":"macvlan-eth0","plugins":[{"type":"macvlan","master":"eth0","mode":"bridge","ipam":{"type":"host-local","ranges":[[{"subnet":"10.12.1.0/24"}]]}}]}`)},
		},
		allocatedDeviceStatusData: runtime.RawExtension{Raw: []byte(`{"cniVersion":"1.0.0","interfaces":[{"mac":"b2:af:6a:f9:12:32","name":"net2,"sandbox":"4"}],"ips":[{"address":"10.12.1.2/24","gateway":"10.12.1.1","interface":0}]}`)},
		networkData:               &resourcev1.NetworkDeviceData{InterfaceName: "net2", IPs: []string{"10.12.1.2/24"}, HardwareAddress: "b2:af:6a:f9:12:32"},
		generateErrorOnAdd:        true,
	},
}

type mockLibCNIConfig struct {
	*libcni.CNIConfig
	lastNetBytes []byte
	lastIfName   string
}

func newMockLibCNIConfig() *mockLibCNIConfig {
	return &mockLibCNIConfig{
		CNIConfig: &libcni.CNIConfig{},
	}
}

func (mlcc *mockLibCNIConfig) AddNetworkList(ctx context.Context, net *libcni.NetworkConfigList, rt *libcni.RuntimeConf) (types.Result, error) {
	requestStatusMap := map[string]*requestStatus{} // key = CNIConfig.Config
	for _, rs := range requestStatusList {
		normalized, err := normalizeSriovConfig(rs.cniConfig.Config.Raw)
		if err != nil {
			normalized = rs.cniConfig.Config.Raw
		}
		requestStatusMap[string(normalized)] = rs
	}

	mlcc.lastNetBytes = net.Bytes
	mlcc.lastIfName = rt.IfName

	normalizedKey, err := normalizeSriovConfig(net.Bytes)
	if err != nil {
		return nil, fmt.Errorf("failed to normalize CNI config: %w", err)
	}

	rs, exist := requestStatusMap[string(normalizedKey)]
	if !exist {
		return nil, fmt.Errorf("CNI config not found")
	}

	if rs.generateErrorOnAdd {
		return nil, fmt.Errorf("injected error on AddNetworkList")
	}

	expectedIfName := rs.cniConfig.IfName
	if rs.expectedIfName != "" {
		expectedIfName = rs.expectedIfName
	}

	if expectedIfName != rt.IfName {
		return nil, fmt.Errorf("ifName not match, expected %q, got %q", expectedIfName, rt.IfName)
	}

	return cni100.NewResult(rs.allocatedDeviceStatusData.Raw)
}

func newResourceClaim(
	deviceRequestAllocationResult []resourcev1.DeviceRequestAllocationResult,
	config []resourcev1.DeviceAllocationConfiguration,
	allocatedDeviceStatus []resourcev1.AllocatedDeviceStatus,
) *resourcev1.ResourceClaim {
	return &resourcev1.ResourceClaim{
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: deviceRequestAllocationResult,
					Config:  config,
				},
			},
			Devices: allocatedDeviceStatus,
		},
	}
}

func normalizeSriovConfig(raw []byte) ([]byte, error) {
	conf := map[string]any{}
	if err := json.Unmarshal(raw, &conf); err != nil {
		return nil, err
	}

	if plugins, ok := conf["plugins"]; ok {
		if list, ok := plugins.([]any); ok {
			for i, entry := range list {
				plugin, ok := entry.(map[string]any)
				if !ok {
					continue
				}
				if pluginType, _ := plugin["type"].(string); pluginType == "sriov" {
					delete(plugin, "deviceID")
					list[i] = plugin
				}
			}
			conf["plugins"] = list
		}
	} else if pluginType, _ := conf["type"].(string); pluginType == "sriov" {
		delete(conf, "deviceID")
	}

	normalized, err := json.Marshal(conf)
	if err != nil {
		return nil, err
	}

	return normalized, nil
}

func TestRuntime_AttachNetworks_SriovDeviceID(t *testing.T) {
	var resolverCalls int
	restore := cni.SetSriovPCIResolverForTest(func(pool, device string) (string, error) {
		resolverCalls++
		if pool != "pool-sriov" || device != "vf-net0" {
			return "", fmt.Errorf("unexpected lookup %s/%s", pool, device)
		}
		return "0000:3b:00.4", nil
	})
	defer restore()

	mlcc := newMockLibCNIConfig()

	sriovConfig := `{"cniVersion":"1.0.0","name":"sriov-net0","plugins":[{"type":"sriov","ipam":{"type":"host-local","ranges":[[{"subnet":"10.10.1.0/24"}]]}}]}`

	rs := &requestStatus{
		Request: "request-sriov",
		Driver:  driverName,
		Pool:    "pool-sriov",
		Device:  "vf-net0",
		cniConfig: &v1alpha1.CNIConfig{
			IfName: "net-sriov",
			Config: runtime.RawExtension{Raw: []byte(sriovConfig)},
		},
		allocatedDeviceStatusData: requestStatusList[0].allocatedDeviceStatusData,
		networkData:               requestStatusList[0].networkData,
	}

	requestStatusList = append(requestStatusList, rs)
	defer func() {
		requestStatusList = requestStatusList[:len(requestStatusList)-1]
	}()

	claim := newResourceClaim(
		[]resourcev1.DeviceRequestAllocationResult{
			{Request: rs.Request, Driver: rs.Driver, Pool: rs.Pool, Device: rs.Device},
		},
		[]resourcev1.DeviceAllocationConfiguration{
			{
				Requests: []string{rs.Request},
				DeviceConfiguration: resourcev1.DeviceConfiguration{
					Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver:     driverName,
						Parameters: rs.getRequestStatus(),
					},
				},
			},
		},
		nil,
	)

	rntm := &cni.Runtime{
		CNIConfig:  mlcc,
		DriverName: driverName,
	}

	if _, err := rntm.AttachNetworks(context.Background(), "pod-id", "pod-uid", "pod-name", "pod-namespace", "pod-net-ns", claim); err != nil {
		t.Fatalf("AttachNetworks returned error: %v", err)
	}

	if len(mlcc.lastNetBytes) == 0 {
		t.Fatalf("expected CNI config to be passed to AddNetworkList")
	}

	conf := map[string]any{}
	if err := json.Unmarshal(mlcc.lastNetBytes, &conf); err != nil {
		t.Fatalf("failed to unmarshal CNI config passed to AddNetworkList: %v", err)
	}

	plugins, ok := conf["plugins"].([]any)
	if !ok || len(plugins) == 0 {
		t.Fatalf("expected plugins in CNI config")
	}

	found := false
	for _, entry := range plugins {
		plugin, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if pluginType, _ := plugin["type"].(string); pluginType == "sriov" {
			if deviceID, _ := plugin["deviceID"].(string); deviceID == "0000:3b:00.4" {
				found = true
				break
			}
		}
	}

	if !found {
		t.Errorf("deviceID was not injected into sriov plugin: %v", conf)
	}

	if resolverCalls == 0 {
		t.Errorf("expected SR-IOV PCI resolver to be invoked")
	}

	if t.Failed() {
		return
	}
}

func TestRuntime_AttachNetworks_DefaultInterfaceName(t *testing.T) {
	var resolverCalls int
	restore := cni.SetSriovPCIResolverForTest(func(pool, device string) (string, error) {
		resolverCalls++
		if pool != "pool-default" || device != "vf-net1" {
			return "", fmt.Errorf("unexpected lookup %s/%s", pool, device)
		}
		return "0000:3b:00.5", nil
	})
	defer restore()

	mlcc := newMockLibCNIConfig()

	sriovConfig := `{"cniVersion":"1.0.0","name":"sriov-net1","plugins":[{"type":"sriov","ipam":{"type":"host-local","ranges":[[{"subnet":"10.10.2.0/24"}]]}}]}`

	rs := &requestStatus{
		Request: "Sriov.Net0",
		Driver:  driverName,
		Pool:    "pool-default",
		Device:  "vf-net1",
		cniConfig: &v1alpha1.CNIConfig{
			Config: runtime.RawExtension{Raw: []byte(sriovConfig)},
		},
		expectedIfName:            "vf-net1",
		allocatedDeviceStatusData: requestStatusList[0].allocatedDeviceStatusData,
		networkData:               requestStatusList[0].networkData,
	}

	requestStatusList = append(requestStatusList, rs)
	defer func() {
		requestStatusList = requestStatusList[:len(requestStatusList)-1]
	}()

	claim := newResourceClaim(
		[]resourcev1.DeviceRequestAllocationResult{
			{Request: rs.Request, Driver: rs.Driver, Pool: rs.Pool, Device: rs.Device},
		},
		[]resourcev1.DeviceAllocationConfiguration{
			{
				Requests: []string{rs.Request},
				DeviceConfiguration: resourcev1.DeviceConfiguration{
					Opaque: &resourcev1.OpaqueDeviceConfiguration{
						Driver:     driverName,
						Parameters: rs.getRequestStatus(),
					},
				},
			},
		},
		nil,
	)

	rntm := &cni.Runtime{
		CNIConfig:  mlcc,
		DriverName: driverName,
	}

	if _, err := rntm.AttachNetworks(context.Background(), "pod-id", "pod-uid", "pod-name", "pod-namespace", "pod-net-ns", claim); err != nil {
		t.Fatalf("AttachNetworks returned error: %v", err)
	}

	if mlcc.lastIfName != rs.expectedIfName {
		t.Fatalf("expected generated ifName %q, got %q", rs.expectedIfName, mlcc.lastIfName)
	}

	if resolverCalls == 0 {
		t.Fatalf("expected SR-IOV PCI resolver to be invoked")
	}
}
