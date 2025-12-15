package sriovnetdev

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/jaypipes/ghw"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/dynamic-resource-allocation/deviceattribute"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cni-dra-driver/apis/v1alpha1"
	"sigs.k8s.io/yaml"
)

var (
	// ErrNilNetworkInfo is returned when the caller passes a nil ghw.NetworkInfo pointer.
	ErrNilNetworkInfo = errors.New("network info is nil")
	// ErrParentNotFound is returned when a VF's corresponding PF cannot be located.
	ErrParentNotFound = errors.New("parent PF not found")
)

var (
	vfPCIByPoolDeviceMu sync.RWMutex
	vfPCIByPoolDevice   = map[string]map[string]string{}

	vfBandwidthMu       sync.RWMutex
	vfBandwidthByDevice = map[string]int64{}

	allocatedDevicesMu sync.RWMutex
	allocatedDevices   = map[string]struct{}{}

	bandwidthProvider atomic.Value // stores *bandwidthProviderHolder

	cachedDevicesMu sync.RWMutex
	cachedDevices   = map[string]resourcev1.Device{}
)

type Builder struct {
	NodeName string
}

// VF represents a single SR-IOV virtual function exposed by the host.
type VF struct {
	ParentPF   *ParentInfo
	Name       string // device name in slice (dns label)
	PCIAddr    string // 0000:3b:00.4
	VendorID   string // 8086
	DeviceID   string // 154c
	Driver     string // iavf, mlx5_core, vfio-pci...
	NetIfName  string // may be empty when bound to vfio
	MACAddress string
	PCIERoot   string // pci<domain>:<bus> from standard attribute
	IsRDMA     bool
}

type ParentInfo struct {
	*ghw.NIC
	SpeedMbps string
}

const (
	// Default path where the ConfigMap is expected to be mounted.
	envVFBandwidthConfigPath = "DRA_VF_BANDWIDTH_CONFIG_PATH"
	// Optional ConfigMap source. If both name and namespace are set, ConfigMap watch will be used.
	envVFBandwidthConfigMapName      = "DRA_VF_BANDWIDTH_CONFIGMAP_NAME"
	envVFBandwidthConfigMapNamespace = "DRA_VF_BANDWIDTH_CONFIGMAP_NAMESPACE"
	envVFBandwidthConfigMapKey       = "DRA_VF_BANDWIDTH_CONFIGMAP_KEY"
	defaultVFBandwidthConfigMapKey   = "vf-bandwidth.yaml"

	defaultVFBandwidthPath = "/etc/cni-dra-driver/vf-bandwidth.yaml"
)

const (
	EnvVFBandwidthConfigPath       = envVFBandwidthConfigPath
	EnvVFBandwidthConfigMapName    = envVFBandwidthConfigMapName
	EnvVFBandwidthConfigMapNS      = envVFBandwidthConfigMapNamespace
	EnvVFBandwidthConfigMapKey     = envVFBandwidthConfigMapKey
	DefaultVFBandwidthConfigMapKey = defaultVFBandwidthConfigMapKey
)

type nodeBandwidthConfig struct {
	// Parents maps a PF key (PCI address) to a map of VF PCI address -> percentage (0-100) of PF bandwidth.
	Parents map[string]map[string]int64 `json:"parents" yaml:"parents"`
}

type bandwidthConfig struct {
	Nodes map[string]nodeBandwidthConfig `json:"nodes" yaml:"nodes"`
}

type BandwidthConfigProvider interface {
	Current() (*bandwidthConfig, error)
}

type bandwidthProviderHolder struct {
	Provider BandwidthConfigProvider
}

func init() {
	bandwidthProvider.Store(&bandwidthProviderHolder{Provider: NewFileBandwidthProvider("")})
}

func SetBandwidthConfigProvider(p BandwidthConfigProvider) {
	if p == nil {
		return
	}
	bandwidthProvider.Store(&bandwidthProviderHolder{Provider: p})
}

func getBandwidthConfigProvider() BandwidthConfigProvider {
	if v := bandwidthProvider.Load(); v != nil {
		if holder, ok := v.(*bandwidthProviderHolder); ok {
			return holder.Provider
		}
	}
	return nil
}

type pfBandwidth struct {
	counterSetName string
	totalMbps      int64
	vfCount        int64
}

func NewBuilder(nodeName string) *Builder {
	return &Builder{NodeName: nodeName}
}

// FilterSriovNetDev separates SR-IOV NICs (and their virtual functions) from a ghw inventory.
func (b *Builder) FilterSriovNetDev(netinfo *ghw.NetworkInfo) ([]VF, *ghw.NetworkInfo, error) {
	if netinfo == nil {
		return nil, nil, ErrNilNetworkInfo
	}

	var (
		sriovVFs []VF
		nonSriov []*ghw.NIC
	)

	parents := make(map[string]struct{})

	for _, nic := range netinfo.NICs {
		if nic == nil {
			continue
		}

		if isSriovNIC(nic) {
			klog.Info("vf was found")
			vf, err := newVF(nic, netinfo.NICs)
			if err == nil {
				sriovVFs = append(sriovVFs, vf)
				parents[cleanPCIAddress(*vf.ParentPF.PCIAddress)] = struct{}{}
				continue
			} else {
				klog.Info("newVF(", vf, ") returned err:", err)
			}
		}
		nonSriov = append(nonSriov, nic)
	}

	// 2nd pass: drop PFs that appear in parents
	filtered := nonSriov[:0]
	for _, nic := range nonSriov {
		if nic.PCIAddress != nil {
			if _, found := parents[cleanPCIAddress(*nic.PCIAddress)]; found {
				continue
			}
		}
		filtered = append(filtered, nic)
	}
	remaining := &ghw.NetworkInfo{NICs: filtered}

	return sriovVFs, remaining, nil
}

func (b *Builder) BuildSriovDevices(vfs []VF) ([]resourcev1.Device, []resourcev1.CounterSet, error) {
	pfBandwidthByPF := map[string]*pfBandwidth{}
	vfsByPF := map[string][]VF{}
	var vfsWithoutPF []VF

	for _, vf := range vfs {
		pfKey := parentKey(vf.ParentPF)
		if pfKey == "" {
			vfsWithoutPF = append(vfsWithoutPF, vf)
			continue
		}

		vfsByPF[pfKey] = append(vfsByPF[pfKey], vf)

		speed, err := strconv.ParseInt(vf.ParentPF.SpeedMbps, 10, 64)
		if err != nil || speed <= 0 {
			continue
		}

		info, found := pfBandwidthByPF[pfKey]
		if !found {
			info = &pfBandwidth{
				counterSetName: bandwidthCounterSetName(pfKey),
				totalMbps:      speed,
			}
			pfBandwidthByPF[pfKey] = info
		}
		// Use the first non-zero speed observed for the PF; ignore deviating speeds.
		if info.totalMbps == 0 {
			info.totalMbps = speed
		}
		info.vfCount++
	}

	devices := []resourcev1.Device{}
	sharedCounters := []resourcev1.CounterSet{}

	interfaceType := v1alpha1.Sriov.String()

	recordVFPCIAddresses(b.NodeName, vfs)
	klog.Info("Cache of VFs' Information: ", vfPCIByPoolDevice)
	klog.Info("Allocated devices cache: ", "count=", len(allocatedDevices))

	cfg, err := loadBandwidthConfig()
	if err != nil {
		klog.Info("failed to load VF bandwidth config; falling back to equal share: ", "err=", err)
	}

	pfKeys := make([]string, 0, len(vfsByPF))
	for key := range vfsByPF {
		pfKeys = append(pfKeys, key)
	}
	sort.Strings(pfKeys)

	allowMultipleAllocations := false

	for _, pfKey := range pfKeys {
		vfList := vfsByPF[pfKey]
		sort.Slice(vfList, func(i, j int) bool { return vfList[i].Name < vfList[j].Name })

		var info *pfBandwidth
		if val, found := pfBandwidthByPF[pfKey]; found {
			info = val
		}

		pfHasAllocatedVFs := false
		for _, vf := range vfList {
			// Visible VF: ensure stale allocation flags are cleared using PCI key.
			UnmarkAllocatedDevice(deviceKey(vf))
		}
		// consider allocated devices that are currently not visible but cached.
		if info != nil && isPfHasAllocatedVFs(info.counterSetName) {
			pfHasAllocatedVFs = true
		}
		klog.Info("PF allocation status: ", "pf=", pfKey, ", allocated=", pfHasAllocatedVFs)

		for _, vf := range vfList {
			var counterConsumption resourcev1.DeviceCounterConsumption
			if info != nil && info.totalMbps > 0 && info.vfCount > 0 {
				share := chooseBandwidthForVF(deviceKey(vf), vf.Name, vf.PCIAddr, pfKey, info, cfg, b.NodeName, pfHasAllocatedVFs)
				if share > 0 {
					q := *resource.NewQuantity(share, resource.DecimalSI)
					counterConsumption = resourcev1.DeviceCounterConsumption{
						CounterSet: info.counterSetName,
						Counters: map[string]resourcev1.Counter{
							"bandwidth": {
								Value: q,
							},
						},
					}
				}
			}

			attributes := map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
				v1alpha1.InterfaceName: {StringValue: &vf.Name},
				v1alpha1.InterfaceType: {StringValue: &interfaceType},
			}

			if vf.PCIAddr != "" {
				addr := vf.PCIAddr
				attributes[v1alpha1.PCIAddress] = resourcev1.DeviceAttribute{StringValue: &addr}
			}

			device := resourcev1.Device{
				Name:       vf.Name,
				Attributes: attributes,
				Capacity: map[resourcev1.QualifiedName]resourcev1.DeviceCapacity{
					v1alpha1.MaxBandwidth: {
						Value: resource.MustParse(vf.ParentPF.SpeedMbps),
					},
				},
				AllowMultipleAllocations: &allowMultipleAllocations,
			}

			if vf.MACAddress != "" {
				device.Attributes[v1alpha1.MacAddress] = resourcev1.DeviceAttribute{StringValue: &vf.MACAddress}
			}

			if vf.PCIERoot != "" {
				device.Attributes[deviceattribute.StandardDeviceAttributePCIeRoot] = resourcev1.DeviceAttribute{StringValue: &vf.PCIERoot}
			}

			if counterConsumption.Counters != nil {
				device.ConsumesCounters = []resourcev1.DeviceCounterConsumption{counterConsumption}
				if bw, ok := counterConsumption.Counters["bandwidth"]; ok {
					if v := bw.Value.Value(); v > 0 {
						vCopy := v
						device.Attributes[v1alpha1.AllocatedBandwidth] = resourcev1.DeviceAttribute{IntValue: &vCopy}
					}
				}
			}

			devices = append(devices, device)
			cacheDevice(device)
		}
	}

	// Handle VFs without a PF key (shouldn't normally happen, but we keep publishing them).
	for _, vf := range vfsWithoutPF {
		attributes := map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
			v1alpha1.InterfaceName: {StringValue: &vf.Name},
			v1alpha1.InterfaceType: {StringValue: &interfaceType},
		}

		if vf.PCIAddr != "" {
			addr := vf.PCIAddr
			attributes[v1alpha1.PCIAddress] = resourcev1.DeviceAttribute{StringValue: &addr}
		}

		device := resourcev1.Device{
			Name:       vf.Name,
			Attributes: attributes,
			Capacity: map[resourcev1.QualifiedName]resourcev1.DeviceCapacity{
				v1alpha1.MaxBandwidth: {
					Value: resource.MustParse(vf.ParentPF.SpeedMbps),
				},
			},
		}
		device.AllowMultipleAllocations = &allowMultipleAllocations

		if vf.MACAddress != "" {
			device.Attributes[v1alpha1.MacAddress] = resourcev1.DeviceAttribute{StringValue: &vf.MACAddress}
		}

		if vf.PCIERoot != "" {
			device.Attributes[deviceattribute.StandardDeviceAttributePCIeRoot] = resourcev1.DeviceAttribute{StringValue: &vf.PCIERoot}
		}

		devices = append(devices, device)
		cacheDevice(device)
	}

	for _, info := range pfBandwidthByPF {
		if info.totalMbps == 0 {
			continue
		}
		q := *resource.NewQuantity(info.totalMbps, resource.DecimalSI)
		sharedCounters = append(sharedCounters, resourcev1.CounterSet{
			Name: info.counterSetName,
			Counters: map[string]resourcev1.Counter{
				"bandwidth": {
					Value: q,
				},
			},
		})
	}

	devices = appendMissingAllocatedDevices(devices)

	return devices, sharedCounters, nil
}

// parentKey returns a stable per-PF key based on PCI address when available.
func parentKey(pf *ParentInfo) string {
	if pf == nil {
		return ""
	}
	if pf.PCIAddress != nil {
		if key := cleanPCIAddress(*pf.PCIAddress); key != "" {
			return key
		}
	}
	if pf.Name != "" {
		return strings.ToLower(pf.Name)
	}
	return ""
}

func bandwidthCounterSetName(pfKey string) string {
	name := strings.ToLower(pfKey)
	repl := strings.NewReplacer(":", "-", ".", "-", "_", "-", "/", "-")
	name = repl.Replace(name)
	name = strings.Trim(name, "-")
	if name == "" {
		return "bandwidth"
	}
	return fmt.Sprintf("%s-bandwidth", name)
}

// isSriovNIC determines whether the provided NIC requires SR-IOV specific handling.
func isSriovNIC(nic *ghw.NIC) bool {
	klog.Info("sriov check: nic=", nic)
	if nic == nil || nic.PCIAddress == nil {
		klog.Info("nic does not have PCIe address")
		return false
	}

	addr := cleanPCIAddress(*nic.PCIAddress)
	if addr == "" {
		klog.Info("nic does not have clean PCIe address")
		return false
	}

	devPath := filepath.Join("/sys/bus/pci/devices", addr)
	if _, err := os.Stat(filepath.Join(devPath, "physfn")); err == nil {
		return true
	} else {
		klog.Info("os.Stat return error:", err)
		return false
	}
}

// newVF materializes a VF description from the raw ghw NIC entry.
func newVF(nic *ghw.NIC, inventory []*ghw.NIC) (VF, error) {
	if nic == nil {
		return VF{}, fmt.Errorf("nil NIC supplied")
	}

	parentInfo, err := findParentNIC(nic, inventory)
	if err != nil {
		return VF{}, err
	}

	vf := VF{
		ParentPF:  parentInfo,
		Name:      nic.Name,
		NetIfName: nic.Name,
	}

	if nic.PCIAddress != nil && *nic.PCIAddress != "" {
		vf.PCIAddr = cleanPCIAddress(*nic.PCIAddress)
		vf.PCIERoot, err = extractRootComplex(vf.PCIAddr)
	}

	if nic.MACAddress != "" {
		vf.MACAddress = nic.MACAddress
	}

	return vf, nil
}

func findParentNIC(nic *ghw.NIC, inventory []*ghw.NIC) (*ParentInfo, error) {
	if nic == nil || nic.PCIAddress == nil {
		return nil, ErrParentNotFound
	}

	addr := cleanPCIAddress(*nic.PCIAddress)
	if addr == "" {
		return nil, ErrParentNotFound
	}

	physfnPath := filepath.Join("/sys/bus/pci/devices", addr, "physfn")
	target, err := filepath.EvalSymlinks(physfnPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrParentNotFound
		}
		return nil, err
	}

	pfAddr := cleanPCIAddress(filepath.Base(target))
	if pfAddr == "" {
		return nil, ErrParentNotFound
	}

	for _, candidate := range inventory {
		if candidate == nil || candidate.PCIAddress == nil {
			continue
		}

		if cleanPCIAddress(*candidate.PCIAddress) == pfAddr {
			speed, err := getSpeed(candidate.Name)
			if err == nil {
				parentInfo := ParentInfo{
					NIC:       candidate,
					SpeedMbps: speed,
				}
				return &parentInfo, nil
			} else {
				klog.Info("getSpeed(", pfAddr, ") err:", err)
			}
		}
	}

	return nil, fmt.Errorf("parent NIC %s not found in inventory", pfAddr)
}

func getSpeed(ifname string) (string, error) {
	data, err := os.ReadFile(filepath.Join("/sys/class/net", ifname, "speed"))
	if err != nil {
		return "0", err
	}
	val, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return "0", err
	}
	if val < 0 {
		return "0", fmt.Errorf("speed unknown for %s", ifname)
	}
	return strconv.Itoa(val), nil
}

func cleanPCIAddress(raw string) string {
	return strings.TrimSpace(strings.ToLower(raw))
}

var pciAddrRe = regexp.MustCompile(`(?i)^[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$`)

func chooseBandwidthForVF(vfKey, vfName, vfPCI, pfKey string, info *pfBandwidth, cfg *bandwidthConfig, nodeName string, pfHasAllocatedVFs bool) int64 {
	defaultShare := info.totalMbps / info.vfCount
	if defaultShare <= 0 {
		defaultShare = 1
	}

	var configuredShare int64
	if cfg != nil {
		configuredShare = cfg.bandwidthForVF(nodeName, pfKey, vfPCI, info.totalMbps)
	}
	desired := defaultShare
	if configuredShare > 0 {
		desired = configuredShare
	}

	vfBandwidthMu.RLock()
	prev, found := vfBandwidthByDevice[vfKey]
	vfBandwidthMu.RUnlock()

	if pfHasAllocatedVFs && found && prev > 0 {
		if prev != desired {
			klog.Info("keeping existing VF bandwidth for allocated PF counter set despite config change: ", "vf=", vfKey, ", keep=", prev, ", requested=", desired)
		}
		return prev
	}

	vfBandwidthMu.Lock()
	vfBandwidthByDevice[vfKey] = desired
	vfBandwidthMu.Unlock()

	return desired
}

func (cfg *bandwidthConfig) bandwidthForVF(nodeName, pfKey, vfPCI string, totalMbps int64) int64 {
	if cfg == nil || nodeName == "" || vfPCI == "" {
		return 0
	}
	nodeCfg, ok := cfg.Nodes[nodeName]
	if !ok {
		return 0
	}
	entries, ok := nodeCfg.Parents[pfKey]
	if !ok {
		return 0
	}
	percent, ok := entries[cleanPCIAddress(vfPCI)]
	if !ok || percent <= 0 {
		return 0
	}
	share := totalMbps * percent / 100
	if share <= 0 {
		return 0
	}
	return share
}

func extractRootComplex(addr string) (string, error) {
	addr = strings.TrimSpace(addr)
	if !pciAddrRe.MatchString(addr) {
		return "", fmt.Errorf("invalid PCI address %q", addr)
	}
	return strings.ToLower(addr[:7]), nil // "dddd:bb"
}

func loadBandwidthConfig() (*bandwidthConfig, error) {
	if provider := getBandwidthConfigProvider(); provider != nil {
		return provider.Current()
	}
	return nil, fmt.Errorf("bandwidth config provider not set")
}

// handle PCIe address as an unique deviceKey
func deviceKey(vf VF) string {
	if vf.PCIAddr != "" {
		return vf.PCIAddr
	}
	return ""
}

func deviceKeyFromResourceDevice(device resourcev1.Device) string {
	if device.Attributes != nil {
		if pci, ok := device.Attributes[v1alpha1.PCIAddress]; ok && pci.StringValue != nil && *pci.StringValue != "" {
			return cleanPCIAddress(*pci.StringValue)
		}
	}
	return ""
}

// MarkAllocatedDevice registers a deviceKey (PCIe address) as allocated to guard against
// changing its bandwidth on subsequent discovery loops.
func MarkAllocatedDevice(deviceKey string) {
	key := resolveDeviceKey(deviceKey)
	if key == "" {
		return
	}
	allocatedDevicesMu.Lock()
	allocatedDevices[key] = struct{}{}
	allocatedDevicesMu.Unlock()
}

// UnmarkAllocatedDevice clears allocation flags for the device.
func UnmarkAllocatedDevice(deviceKey string) {
	key := resolveDeviceKey(deviceKey)
	if key == "" {
		return
	}

	allocatedDevicesMu.Lock()
	delete(allocatedDevices, key)
	allocatedDevicesMu.Unlock()
}

func isAllocated(key string) bool {
	key = cleanPCIAddress(key)
	allocatedDevicesMu.RLock()
	defer allocatedDevicesMu.RUnlock()
	_, ok := allocatedDevices[key]
	return ok
}

// isPfHasAllocatedVFs checks cached devices for allocations that consume the PF's counter set.
func isPfHasAllocatedVFs(counterSetName string) bool {
	if counterSetName == "" {
		return false
	}
	cachedDevicesMu.RLock()
	defer cachedDevicesMu.RUnlock()
	for _, dev := range cachedDevices {
		if !isAllocated(deviceKeyFromResourceDevice(dev)) {
			continue
		}
		for _, cc := range dev.ConsumesCounters {
			if cc.CounterSet == counterSetName {
				return true
			}
		}
	}
	return false
}

// return clean PCIe address as deviceKey
func resolveDeviceKey(key string) string {
	if key == "" {
		return ""
	}
	if pciAddrRe.MatchString(key) {
		return cleanPCIAddress(key)
	}

	// Try to resolve from cached VF PCI map across pools.
	vfPCIByPoolDeviceMu.RLock()
	for _, poolDevices := range vfPCIByPoolDevice {
		if addr, ok := poolDevices[key]; ok {
			vfPCIByPoolDeviceMu.RUnlock()
			return cleanPCIAddress(addr)
		}
	}
	vfPCIByPoolDeviceMu.RUnlock()

	return ""
}

func cacheDevice(device resourcev1.Device) {
	if device.Name == "" {
		return
	}
	cachedDevicesMu.Lock()
	defer cachedDevicesMu.Unlock()
	cachedDevices[device.Name] = device
}

func appendMissingAllocatedDevices(devices []resourcev1.Device) []resourcev1.Device {
	nameSet := make(map[string]struct{}, len(devices))
	for _, dev := range devices {
		nameSet[dev.Name] = struct{}{}
	}

	cachedDevicesMu.RLock()
	defer cachedDevicesMu.RUnlock()

	for name, dev := range cachedDevices {
		if _, exists := nameSet[name]; exists {
			continue
		}
		key := deviceKeyFromResourceDevice(dev)
		if key == "" {
			key = name
		}
		if !isAllocated(key) {
			continue
		}
		devices = append(devices, dev)
	}

	return devices
}

type fileBandwidthProvider struct {
	path string
}

func NewFileBandwidthProvider(path string) BandwidthConfigProvider {
	return &fileBandwidthProvider{path: path}
}

func (p *fileBandwidthProvider) Current() (*bandwidthConfig, error) {
	path := p.path
	if path == "" {
		path = os.Getenv(envVFBandwidthConfigPath)
	}
	if path == "" {
		path = defaultVFBandwidthPath
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	cfg := &bandwidthConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}

	return cfg, nil
}

// PCIAddressForDevice returns the PCI address for the given device in the specified pool.
// It first consults the cache populated during discovery and falls back to scanning the host
// when the cache has not been populated yet.
func PCIAddressForDevice(pool string, device string) (string, error) {
	if device == "" {
		return "", fmt.Errorf("device name must not be empty")
	}

	vfPCIByPoolDeviceMu.RLock()
	addr, ok := getCachedVFPCIAddress(pool, device)
	vfPCIByPoolDeviceMu.RUnlock()
	if ok {
		return addr, nil
	}

	return "", fmt.Errorf("PCI address for device %q in pool %q not found", device, pool)
}

func recordVFPCIAddresses(pool string, vfs []VF) {
	tmp := make(map[string]string, len(vfs))
	for _, vf := range vfs {
		if vf.Name == "" || vf.PCIAddr == "" {
			continue
		}
		tmp[vf.Name] = vf.PCIAddr
	}

	vfPCIByPoolDeviceMu.Lock()
	defer vfPCIByPoolDeviceMu.Unlock()
	vfPCIByPoolDevice[pool] = tmp
}

func getCachedVFPCIAddress(pool, device string) (string, bool) {
	if poolDevices, ok := vfPCIByPoolDevice[pool]; ok {
		if addr, ok := poolDevices[device]; ok {
			return addr, true
		}
	}
	return "", false
}
