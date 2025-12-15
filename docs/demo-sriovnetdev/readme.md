# Demo with sriov-cni

This demo shows an example of how to handle SR-IOV NIC devices as `Partitionable Devices` with DRA API. This feature enables you to design bandwidth for each SR-IOV NIC VFs for the users or cluster admins.

Build and push the image (the image must also be set in `deployments/cni-dra-driver_sriov.yaml`):

```sh
make push-image REGISTRY=localhost:5000/kubernetes-sigs VERSION=latest
```

Create your cluster and `DynamicResourceAllocation`, `DRAResourceClaimDeviceStatus`, `DRAConsumableCapacity` and `DRAPartitionableDevices` feature gates enabled.
Here is the example for creating cluster with kubeadm and its [config file](./kudeadm-config-dra.yaml):

```sh
sudo kubeadm init --config kubeadm-config-dra.yaml
```

And join your worker nodes:

Build and install sriov-cni into each node under `/opt/cni/bin`.
Please refer to the repository below:

https://github.com/k8snetworkplumbingwg/sriov-cni

Deploy a generic device class for network interfaces:

```sh
kubectl apply -f docs/demo-sriovnetdev/deviceclasses.yaml
```

Deploy a config map for setting bandwidth for each VF. Please refer to the [Example/Design VFs" Bandwidth](#design-vfs-bandwidth) section to know how to write it for your own environment.

```sh
kubectl apply -f docs/demo-sriovnetdev/vf-bandwidth-configmap.yaml
```


Deploy the CNI-DRA-Driver:

```sh
kubectl apply -f deployments/cni-dra-driver_sriov.yaml
kubectl set image daemonset/cni-dra-driver cni-dra-driver=localhost:5000/kubernetes-sigs/cni-dra-driver:latest
```

## Example

### Environment Example

* node0 : control-plane
* node1 :
  * Intel E810 : 100 Gbps, 2 VFs are created under it.
* node2 :
  * Mellanox ConnectX-6: 100 Gbps, 2 VFs are created under it.

![environment-example](./environment-example.png)

### Design VFs' bandwidth

The sample is [here](./vf-bandwidth-configmap.yaml). You can specify VFs with PCIe address as key and set the percentage of their parent NIC bandwidth as value.

Deploy config map and check it:

```sh
$ kubectl apply -f docs/demo-sriovnetdev/vf-bandwidth-configmap.yaml
configmap/vf-bandwidth created
$ kubectl get cm vf-bandwidth
NAME           DATA   AGE
vf-bandwidth   1      77s
```

Deploy the CNI DRA Driver:

```sh
kubectl apply -f deployments/cni-dra-driver_sriov.yaml
kubectl set image daemonset/cni-dra-driver cni-dra-driver=localhost:5000/kubernetes-sigs/cni-dra-driver:latest
```

Check bandwidth assignment in the resource slice. You can see the VFs assigned bandwidth as following the config map:

```sh
$ kubectl get resourceslice
NAME                                        NODE    DRIVER                        POOL      AGE
node0-cni.dra.networking.x-k8s.io-nqgq6     node0   cni.dra.networking.x-k8s.io   node0     35s
node1-cni.dra.networking.x-k8s.io-7wth2     node1   cni.dra.networking.x-k8s.io   node1     37s
node2-cni.dra.networking.x-k8s.io-n4hd8     node2   cni.dra.networking.x-k8s.io   node2     37s

$ kubectl get resourceslice node1-cni.dra.networking.x-k8s.io-7wth2 -o yaml
apiVersion: resource.k8s.io/v1
kind: ResourceSlice
metadata:
  creationTimestamp: "2025-12-15T03:38:53Z"
  generateName: node1-cni.dra.networking.x-k8s.io-
  generation: 1
  name: node1-cni.dra.networking.x-k8s.io-7wth2
  ownerReferences:
  - apiVersion: v1
    controller: true
    kind: Node
    name: node1
    uid: 996ab391-4dce-45cb-8c26-7f5fd544324c
  resourceVersion: "1484074"
  uid: e18739e3-0435-4090-9e93-c87d34660fdf
spec:
  devices:
  - allowMultipleAllocations: false
    attributes:
      cni.dra.networking.x-k8s.io/allocatedBandwidth:
        int: 80000
      cni.dra.networking.x-k8s.io/interfaceName:
        string: enp168s0f0v0
      cni.dra.networking.x-k8s.io/interfaceType:
        string: Sriov
      cni.dra.networking.x-k8s.io/pciAddress:
        string: 0000:a8:01.0
      resource.kubernetes.io/pcieRoot:
        string: 0000:a8
    capacity:
      cni.dra.networking.x-k8s.io/maxBandwidth:
        value: 100k
    consumesCounters:
    - counterSet: 0000-a8-00-0-bandwidth
      counters:
        bandwidth:
          value: 80k
    name: enp168s0f0v0
  - allowMultipleAllocations: false
    attributes:
      cni.dra.networking.x-k8s.io/allocatedBandwidth:
        int: 20000
      cni.dra.networking.x-k8s.io/interfaceName:
        string: enp168s0f0v1
      cni.dra.networking.x-k8s.io/interfaceType:
        string: Sriov
      cni.dra.networking.x-k8s.io/pciAddress:
        string: 0000:a8:01.1
      resource.kubernetes.io/pcieRoot:
        string: 0000:a8
    capacity:
      cni.dra.networking.x-k8s.io/maxBandwidth:
        value: 100k
    consumesCounters:
    - counterSet: 0000-a8-00-0-bandwidth
      counters:
        bandwidth:
          value: 20k
    name: enp168s0f0v1
...

  driver: cni.dra.networking.x-k8s.io
  nodeName: node1
  pool:
    generation: 1
    name: node1
    resourceSliceCount: 1
  sharedCounters:
  - counters:
      bandwidth:
        value: 100k
    name: 0000-a8-00-0-bandwidth
```

The name of `sharedCounter` includes the parent PF's PCIe address.
And each VF has a counter `bandwidth` which equals the value you set in config map.

The parent PF is not advertised in resource slice. If a PF does not have any VFs, it is advertised in it.

The resource slice for node2 is also created similarly, includes ens1f0v0, ens1f0v1 and set the bandwidth you specified in the config map.

### Deploy Pods

The samples are [pod-a.yaml](./pod-a.yaml) and [pod-b.yaml](./pod-b.yaml), They include the resource claim template which has a filter by CEL. They filter the `Sriov` NICs, which has more than 50000[Mbps]=50[Gbps] bandwidth.

```yaml
          - cel:
              expression: >
                "interfaceType" in device.attributes["cni.dra.networking.x-k8s.io"] &&
                device.attributes["cni.dra.networking.x-k8s.io"].interfaceType == "Sriov" &&
                "allocatedBandwidth" in device.attributes["cni.dra.networking.x-k8s.io"] &&
                device.attributes["cni.dra.networking.x-k8s.io"].allocatedBandwidth > 50000
```

And you should specify the `sriov-cni` and write the network setting like an IP address in `config.opaque` section.

Deploy Pods:

```sh
kubectl apply -f docs/demo-sriovnetdev/pod-a.yaml
kubectl apply -f docs/demo-sriovnetdev/pod-b.yaml
```

Check the Pods:

```sh
$ kubectl get pod
NAME                      READY   STATUS    RESTARTS   AGE
cni-dra-driver-gm2th      1/1     Running   0          29m
cni-dra-driver-q2npx      1/1     Running   0          29m
cni-dra-driver-s4cgp      1/1     Running   0          29m
demo-sriovnetdev-pod-a   1/1     Running   0          2m42s
demo-sriovnetdev-pod-b   1/1     Running   0          2m36s
```

Check the resource claim:

```sh
$ kubectl get resourceclaim
NAME                                  STATE                AGE
demo-sriovnetdev-pod-a-sriov-j2w4z   allocated,reserved   4m21s
demo-sriovnetdev-pod-b-sriov-mm2h2   allocated,reserved   4m15s
```

```sh
$ kubectl get resourceclaim demo-sriovnetdev-pod-b-sriov-mm2h2 -o yaml
apiVersion: resource.k8s.io/v1
kind: ResourceClaim
metadata:
  annotations:
    resource.kubernetes.io/pod-claim-name: sriov
...

status:
  allocation:
    devices:
      config:
      - opaque:
          driver: cni.dra.networking.x-k8s.io
          parameters:
            apiVersion: cni.networking.x-k8s.io/v1alpha1
            config:
              cniVersion: 1.0.0
              name: sriov-net1
              plugins:
              - ipam:
                  addresses:
                  - address: 192.168.130.120/24
                  type: static
                type: sriov
            kind: CNI
        requests:
        - sriov-net1
        source: FromClaim
      results:
      - device: enp168s0f0v0
        driver: cni.dra.networking.x-k8s.io
        pool: node1
        request: sriov-net1
    nodeSelector:
      nodeSelectorTerms:
      - matchFields:
        - key: metadata.name
          operator: In
          values:
          - node1
  devices:
  - conditions: null
    data:
      cniVersion: 1.0.0
      interfaces:
      - mac: ba:24:e4:d1:09:e4
        mtu: 1500
        name: enp168s0f0v0
        sandbox: /var/run/netns/30d47a3b-b264-448c-9fb7-5b371339b64d
      ips:
      - address: 192.168.130.120/24
        interface: 0
    device: enp168s0f0v0
    driver: cni.dra.networking.x-k8s.io
    networkData:
      hardwareAddress: ba:24:e4:d1:09:e4
      interfaceName: enp168s0f0v0
      ips:
      - 192.168.130.120/24
    pool: node1
  reservedFor:
  - name: demo-sriovnetdev-pod-b
    resource: pods
    uid: ce5ad644-fb61-46cd-af36-beec6a836a07
```

The resource claim shows the allocated device information in the `status`. In this example case, you can see that the `enp168s0f0v0` on node1 allocated to the `demo-sriovnetdev-pod-b`. You requested the SR-IOV NIC with the bandwidth more than 50000 [Mbps], so `enp168s0f0v0`(= 80000 [Mbps]) was scheduled instead of `enp168s0f0v1`

You can also check the resource claim status of `demo-sriovnetdev-pod-a`, `ens1f0v1` which has 60000 [Mbps] bandwidth was allocated instead of `ens1f0v0`.

### Change the bandwidth configuration

You can change the bandwidth configuration about VFs by editing config map `vf-bandwidth`. But you cannot change the VFs' bandwidth configuration when a VF which has the same parent PF is allocated to a Pod.

When the CNI DRA Driver failed to change the bandwidth config due to this restriction, you can see the log of the CNI DRA Driver's Pod like below.

```
I1215 05:14:11.654297   92270 sriovnetdev.go:544] keeping existing VF bandwidth for allocated PF counter set despite config change: vf=0000:98:00.2, keep=40000, requested=30000
```

## Future work

* Support `rdma-cni` about Mellanox ConnectX
* Refactoring dirty code
