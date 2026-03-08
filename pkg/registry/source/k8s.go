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
	annotationKCEPorts      = "io.kwai.kce.ports.inference-container"
	defaultKVEventPort      = "5557"
	defaultKVEventPortName  = "AUTO_PORT5"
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
		// Try to get KV event port from KCE ports annotation
		if port := getKCEPort(pod, defaultKVEventPortName); port != "" {
			kvEndpoint = fmt.Sprintf("tcp://%s:%s", pod.Status.PodIP, port)
		} else {
			kvEndpoint = fmt.Sprintf("tcp://%s:%s", pod.Status.PodIP, defaultKVEventPort)
		}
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

// kcePort represents a port entry in the io.kwai.kce.ports annotation.
type kcePort struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// getKCEPort extracts a named port from io.kwai.kce.ports.inference-container annotation.
// Format: [{"name":"AUTO_PORT0","value":"21026"},{"name":"AUTO_PORT5","value":"21031"}]
func getKCEPort(pod *corev1.Pod, portName string) string {
	portsJSON := podAnnotation(pod, annotationKCEPorts)
	if portsJSON == "" {
		return ""
	}
	var ports []kcePort
	if err := json.Unmarshal([]byte(portsJSON), &ports); err != nil {
		return ""
	}
	for _, p := range ports {
		if p.Name == portName {
			return p.Value
		}
	}
	return ""
}

// inferServicePort extracts the inference serving port from pod annotations.
// Reads AUTO_PORT3 from KCE ports (convention), falls back to container ports.
func inferServicePort(pod *corev1.Pod) string {
	// KCE ports: AUTO_PORT3 is the inference service port
	if port := getKCEPort(pod, "AUTO_PORT3"); port != "" {
		return port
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
