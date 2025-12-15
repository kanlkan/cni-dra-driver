package sriovnetdev

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"
)

// configMapBandwidthProvider watches a ConfigMap and caches the parsed bandwidthConfig.
type configMapBandwidthProvider struct {
	namespace string
	name      string
	key       string

	cfg     atomic.Pointer[bandwidthConfig]
	errMu   sync.RWMutex
	lastErr error
}

func NewConfigMapBandwidthProvider(ctx context.Context, client kubernetes.Interface, namespace, name, key string) (BandwidthConfigProvider, error) {
	if namespace == "" || name == "" {
		return nil, fmt.Errorf("namespace and name must be set for ConfigMap bandwidth provider")
	}
	if key == "" {
		key = defaultVFBandwidthConfigMapKey
	}

	p := &configMapBandwidthProvider{
		namespace: namespace,
		name:      name,
		key:       key,
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		client,
		0,
		informers.WithNamespace(namespace),
	)
	informer := factory.Core().V1().ConfigMaps().Informer()

	informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    p.handle,
		UpdateFunc: func(_, newObj interface{}) { p.handle(newObj) },
		DeleteFunc: p.handleDelete,
	})

	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return nil, fmt.Errorf("failed to sync ConfigMap informer for %s/%s", namespace, name)
	}

	return p, nil
}

func (p *configMapBandwidthProvider) Current() (*bandwidthConfig, error) {
	if cfg := p.cfg.Load(); cfg != nil {
		return cfg, nil
	}

	p.errMu.RLock()
	defer p.errMu.RUnlock()
	if p.lastErr != nil {
		return nil, p.lastErr
	}

	return nil, fmt.Errorf("bandwidth config not yet available from ConfigMap %s/%s", p.namespace, p.name)
}

func (p *configMapBandwidthProvider) handle(obj interface{}) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm == nil {
		return
	}
	if cm.Name != p.name || cm.Namespace != p.namespace {
		return
	}

	data, found := cm.Data[p.key]
	if !found {
		p.setError(fmt.Errorf("configmap %s/%s missing key %q", p.namespace, p.name, p.key))
		return
	}

	cfg := &bandwidthConfig{}
	if err := yaml.Unmarshal([]byte(data), cfg); err != nil {
		p.setError(fmt.Errorf("failed to parse bandwidth config from %s/%s: %w", p.namespace, p.name, err))
		return
	}

	p.cfg.Store(cfg)
	p.setError(nil)
	klog.Info("updated VF bandwidth config from ConfigMap", "configmap", fmt.Sprintf("%s/%s", p.namespace, p.name))
}

func (p *configMapBandwidthProvider) handleDelete(obj interface{}) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm == nil {
		return
	}
	if cm.Name != p.name || cm.Namespace != p.namespace {
		return
	}
	p.cfg.Store(nil)
	p.setError(fmt.Errorf("configmap %s/%s deleted", p.namespace, p.name))
}

func (p *configMapBandwidthProvider) setError(err error) {
	p.errMu.Lock()
	defer p.errMu.Unlock()
	p.lastErr = err
}
