package source

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/registry"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

const (
	labelApp                = "app"
	labelAppValue           = "inference-service"
	labelModelName          = "serving.kwai.io/model-name"
	labelModelNameFallback  = "model-name"
	annotationKVEndpoint    = "lucario.zoe.im/kv-event-endpoint"
	annotationPorts         = "kwai.io/ports"
	defaultKVEventPort      = "5557"
)

// K8sSource watches Kubernetes pods and emits engine events.
type K8sSource struct {
	client    kubernetes.Interface
	namespace string
	logger    *slog.Logger
}

// K8sSourceOption configures a K8sSource.
type K8sSourceOption func(*K8sSource)

// WithK8sNamespace restricts the watch to a specific namespace.
// Empty string means all namespaces.
func WithK8sNamespace(ns string) K8sSourceOption {
	return func(s *K8sSource) { s.namespace = ns }
}

// WithK8sLogger sets the logger.
func WithK8sLogger(logger *slog.Logger) K8sSourceOption {
	return func(s *K8sSource) { s.logger = logger }
}

// NewK8sSource creates a Kubernetes discovery source.
func NewK8sSource(client kubernetes.Interface, opts ...K8sSourceOption) *K8sSource {
	s := &K8sSource{
		client: client,
		logger: slog.Default(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *K8sSource) Name() string { return "kubernetes" }

// Watch starts an informer that watches pods with label app=inference-service
// and sends engine events.
func (s *K8sSource) Watch(ctx context.Context, events chan<- registry.Event) error {
	ns := s.namespace
	if ns == "" {
		ns = metav1.NamespaceAll
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		s.client,
		0,
		informers.WithNamespace(ns),
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = fmt.Sprintf("%s=%s", labelApp, labelAppValue)
		}),
	)

	podInformer := factory.Core().V1().Pods().Informer()
	podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			pod, ok := obj.(*corev1.Pod)
			if !ok {
				return
			}
			if e, ok := s.podToEngine(pod); ok {
				select {
				case events <- registry.Event{Type: registry.EventAdd, Engine: e}:
				case <-ctx.Done():
				}
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			pod, ok := newObj.(*corev1.Pod)
			if !ok {
				return
			}
			if !isPodReady(pod) {
				select {
				case events <- registry.Event{
					Type:   registry.EventRemove,
					Engine: engine.Engine{ID: pod.Name},
				}:
				case <-ctx.Done():
				}
				return
			}
			if e, ok := s.podToEngine(pod); ok {
				select {
				case events <- registry.Event{Type: registry.EventUpdate, Engine: e}:
				case <-ctx.Done():
				}
			}
		},
		DeleteFunc: func(obj interface{}) {
			pod, ok := obj.(*corev1.Pod)
			if !ok {
				tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
				if !ok {
					return
				}
				pod, ok = tombstone.Obj.(*corev1.Pod)
				if !ok {
					return
				}
			}
			select {
			case events <- registry.Event{
				Type:   registry.EventRemove,
				Engine: engine.Engine{ID: pod.Name},
			}:
			case <-ctx.Done():
			}
		},
	})

	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	s.logger.Info("k8s source watching pods", "namespace", ns)
	<-ctx.Done()
	return ctx.Err()
}

func (s *K8sSource) podToEngine(pod *corev1.Pod) (engine.Engine, bool) {
	if !isPodReady(pod) {
		return engine.Engine{}, false
	}

	model := podLabel(pod, labelModelName)
	if model == "" {
		model = podLabel(pod, labelModelNameFallback)
	}

	kvEndpoint := podAnnotation(pod, annotationKVEndpoint)
	if kvEndpoint == "" {
		kvEndpoint = fmt.Sprintf("tcp://%s:%s", pod.Status.PodIP, defaultKVEventPort)
	}

	dc := dcFromNodeName(pod.Spec.NodeName)

	addr := pod.Status.PodIP
	if port := inferServicePort(pod); port != "" {
		addr = addr + ":" + port
	}

	e := engine.Engine{
		ID:              pod.Name,
		Address:         addr,
		Model:           model,
		Labels:          pod.Labels,
		Status:          engine.EngineStatusHealthy,
		PodName:         pod.Name,
		Namespace:       pod.Namespace,
		DC:              dc,
		KVEventEndpoint: kvEndpoint,
	}
	return e, true
}

func isPodReady(pod *corev1.Pod) bool {
	if pod.Status.PodIP == "" {
		return false
	}
	if pod.DeletionTimestamp != nil {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func podLabel(pod *corev1.Pod, key string) string {
	if pod.Labels == nil {
		return ""
	}
	return pod.Labels[key]
}

func podAnnotation(pod *corev1.Pod, key string) string {
	if pod.Annotations == nil {
		return ""
	}
	return pod.Annotations[key]
}

// dcFromNodeName extracts datacenter from node name (splits[1]).
func dcFromNodeName(nodeName string) string {
	parts := strings.Split(nodeName, "-")
	if len(parts) > 1 {
		return parts[1]
	}
	return ""
}

// inferServicePort tries to extract the serving port from the pod.
// Checks kwai.io/ports annotation first, then falls back to first container port.
func inferServicePort(pod *corev1.Pod) string {
	if portsJSON := podAnnotation(pod, annotationPorts); portsJSON != "" {
		var ports map[string]interface{}
		if err := json.Unmarshal([]byte(portsJSON), &ports); err == nil {
			// Look for common port keys
			for _, key := range []string{"http", "grpc", "serving"} {
				if v, ok := ports[key]; ok {
					return fmt.Sprintf("%v", v)
				}
			}
		}
	}
	// Fall back to first container port.
	for _, c := range pod.Spec.Containers {
		for _, p := range c.Ports {
			if p.ContainerPort > 0 {
				return fmt.Sprintf("%d", p.ContainerPort)
			}
		}
	}
	return ""
}
