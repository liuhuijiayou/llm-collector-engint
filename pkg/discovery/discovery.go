// Package discovery maintains inference instances discovered from Kubernetes Pods.
package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/workqueue"
)

const maxRetries = 15

// ScheduleRole 标识候选 Worker 在调度中的角色，与 gRPC 协议 ScheduleRole 对应。
type ScheduleRole int

const (
	// ScheduleRoleUnspecified 表示未指定 Worker 角色。
	ScheduleRoleUnspecified ScheduleRole = iota
	// ScheduleRolePD 表示 P&D 同机 Worker。
	ScheduleRolePD
	// ScheduleRolePrefill 表示 PD 分离场景中的 Prefill Worker。
	ScheduleRolePrefill
)

// InstanceLabel 是 Kubernetes Pod 上标记 Worker 角色的标签键。
const InstanceLabel = "wanqing.inference.instance/role"

const (
	// PrefillInstance 标记 PD 分离场景中的 Prefill Worker。
	PrefillInstance = "prefill"
	// DecodeInstance 标记 PD 分离场景中的 Decode Worker。
	DecodeInstance = "decode"
)

// scheduleRoleFromLabels 根据 Pod 上的 InstanceLabel 推断 Worker 的调度角色。
//
// 标签值为 prefill → ScheduleRolePrefill；标签值为 decode 或其他非空值 →
// ScheduleRolePD（P&D 同机）；标签缺失时回退到 ScheduleRoleUnspecified。
func scheduleRoleFromLabels(labels map[string]string) ScheduleRole {
	switch labels[InstanceLabel] {
	case PrefillInstance:
		return ScheduleRolePrefill
	case DecodeInstance:
		return ScheduleRolePD
	case "":
		return ScheduleRoleUnspecified
	default:
		// 既非 prefill 也非 decode 的标签视为 P&D 同机 Worker。
		return ScheduleRolePD
	}
}

type Instance struct {
	ClusterName string
	PodUID      string
	ModelName   string
	Address     string
	PodIP       string
	Role        ScheduleRole
	Protocol    string
	Namespace   string
	Name        string
	Labels      map[string]string
	DC          string
	DPRank      *int `json:"dp_rank,omitempty"`
}

func (i Instance) NamespacedName() string { return i.Namespace + "/" + i.Name }

type InstanceKey struct {
	ClusterName string
	PodUID      string
}

type Discovery struct {
	cancel     context.CancelFunc
	excludedDC string
	portEnvKey string

	controllers map[string]*podController
	queue       workqueue.RateLimitingInterface

	mu                sync.RWMutex
	instances         map[InstanceKey]Instance
	byModel           map[string]map[InstanceKey]struct{}
	onInstanceRemoved func(InstanceKey)
	wg                sync.WaitGroup
	closeOnce         sync.Once
}

// SetInstanceRemovedHandler registers the owner callback for removed instances.
func (d *Discovery) SetInstanceRemovedHandler(handler func(InstanceKey)) {
	d.mu.Lock()
	d.onInstanceRemoved = handler
	d.mu.Unlock()
}

func New(ctx, syncCtx context.Context, kubeconfigs map[string]string, excludedDC, portEnvKey string) (*Discovery, error) {
	if portEnvKey == "" {
		portEnvKey = defaultPortEnvKey
	}
	ctx, cancel := context.WithCancel(ctx)
	d := &Discovery{
		cancel:      cancel,
		excludedDC:  excludedDC,
		portEnvKey:  portEnvKey,
		controllers: make(map[string]*podController, len(kubeconfigs)),
		queue:       workqueue.NewNamedRateLimitingQueue(workqueue.DefaultControllerRateLimiter(), "inference-instance-discovery"),
		instances:   make(map[InstanceKey]Instance),
		byModel:     make(map[string]map[InstanceKey]struct{}),
	}

	for clusterName, kubeconfig := range kubeconfigs {
		controller, err := newPodController(clusterName, kubeconfig, d.enqueue)
		if err != nil {
			d.Close()
			return nil, fmt.Errorf("cluster %q: %w", clusterName, err)
		}
		d.controllers[clusterName] = controller
	}
	for _, controller := range d.controllers {
		controller.start(ctx)
	}
	for _, controller := range d.controllers {
		if !controller.waitForCacheSync(syncCtx) {
			d.Close()
			return nil, fmt.Errorf("cluster %q: Pod informer cache sync failed: %w", controller.clusterName, syncCtx.Err())
		}
	}

	models := make(map[string]struct{})
	for _, controller := range d.controllers {
		for _, modelName := range controller.indexer.ListIndexFuncValues(modelNameIndex) {
			models[modelName] = struct{}{}
		}
	}
	for modelName := range models {
		if err := d.rebuildModel(modelName); err != nil {
			d.Close()
			return nil, err
		}
	}

	d.wg.Add(1)
	go d.worker()
	return d, nil
}

func (d *Discovery) Close() {
	d.closeOnce.Do(func() {
		d.cancel()
		d.queue.ShutDown()
		d.wg.Wait()
		for _, controller := range d.controllers {
			controller.factory.Shutdown()
		}
	})
}

// GetInstance returns the current instance identified by cluster and Pod UID.
func (d *Discovery) GetInstance(clusterName, podUID string) (Instance, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	instance, ok := d.instances[InstanceKey{ClusterName: clusterName, PodUID: podUID}]
	if !ok {
		return Instance{}, false
	}
	instance.Labels = cloneLabels(instance.Labels)
	return instance, true
}

// ListInstances returns instances matching the non-empty filters in unspecified order.
func (d *Discovery) ListInstances(modelName, address string) []Instance {
	d.mu.RLock()
	defer d.mu.RUnlock()

	instances := make([]Instance, 0)
	appendInstance := func(instance Instance) {
		if address != "" && instance.Address != address {
			return
		}
		instance.Labels = cloneLabels(instance.Labels)
		instances = append(instances, instance)
	}
	if modelName != "" {
		for key := range d.byModel[modelName] {
			appendInstance(d.instances[key])
		}
		return instances
	}
	for _, instance := range d.instances {
		appendInstance(instance)
	}
	return instances
}

func cloneLabels(labels map[string]string) map[string]string {
	cloned := make(map[string]string, len(labels))
	for key, value := range labels {
		cloned[key] = value
	}
	return cloned
}

func (d *Discovery) enqueue(modelName string) {
	if modelName != "" {
		d.queue.Add(modelName)
	}
}

func (d *Discovery) worker() {
	defer d.wg.Done()
	for d.processNextWorkItem() {
	}
}

func (d *Discovery) processNextWorkItem() bool {
	item, shutdown := d.queue.Get()
	if shutdown {
		return false
	}
	defer d.queue.Done(item)

	modelName, ok := item.(string)
	if !ok {
		d.queue.Forget(item)
		return true
	}
	if err := d.rebuildModel(modelName); err == nil {
		d.queue.Forget(item)
	} else if d.queue.NumRequeues(item) < maxRetries {
		slog.Warn("rebuild discovery model instances", "model", modelName, "error", err)
		d.queue.AddRateLimited(item)
	} else {
		slog.Error("drop discovery model update", "model", modelName, "error", err)
		d.queue.Forget(item)
	}
	return true
}

func (d *Discovery) rebuildModel(modelName string) error {
	next := make(map[InstanceKey]Instance)
	for _, controller := range d.controllers {
		objects, err := controller.indexer.ByIndex(modelNameIndex, modelName)
		if err != nil {
			return fmt.Errorf("cluster %q: read model %q Pod index: %w", controller.clusterName, modelName, err)
		}
		for _, object := range objects {
			pod, ok := object.(*corev1.Pod)
			if !ok {
				continue
			}
			instance := instanceFromPod(pod.DeepCopy(), d.portEnvKey)
			if instance == nil || d.excludedDC != "" && strings.TrimSpace(instance.DC) == d.excludedDC {
				continue
			}
			instance.ClusterName = controller.clusterName
			key := InstanceKey{ClusterName: instance.ClusterName, PodUID: instance.PodUID}
			if _, exists := next[key]; !exists {
				next[key] = *instance
			}
		}
	}

	d.mu.Lock()
	removed := make([]InstanceKey, 0)
	for key := range d.byModel[modelName] {
		if _, exists := next[key]; !exists {
			removed = append(removed, key)
		}
		delete(d.instances, key)
	}
	if len(next) == 0 {
		delete(d.byModel, modelName)
	} else {
		keys := make(map[InstanceKey]struct{}, len(next))
		for key, instance := range next {
			d.instances[key] = instance
			keys[key] = struct{}{}
		}
		d.byModel[modelName] = keys
	}
	handler := d.onInstanceRemoved
	d.mu.Unlock()
	if handler != nil {
		for _, key := range removed {
			handler(key)
		}
	}
	return nil
}
