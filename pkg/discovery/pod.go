package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	informerv1 "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	modelNameIndex            = "modelName"
	modelServiceNameLabel     = "modelServiceName"
	modelServiceNameEnv       = "MODEL_SERVICE_NAME"
	modelNameEnv              = "MODEL_NAME"
	portsAnnotation           = "io.kwai.kce.ports.inference-container"
	assignedReplicaAnnotation = "serving.kwai.io/assigned-replica"
	trafficSheddingLabel      = "traffic-shedding"
	inferencePoolLabel        = "llm-inference-pool"
	rdmaDomainKey             = "node.network.rdma/pod"
	defaultPortEnvKey         = "AUTO_PORT3"
)

type podController struct {
	clusterName string
	factory     informers.SharedInformerFactory
	informer    informerv1.PodInformer
	indexer     cache.Indexer
	enqueue     func(string)
}

func newPodController(clusterName, kubeconfig string, enqueue func(string)) (*podController, error) {
	config, err := clientcmd.NewClientConfigFromBytes([]byte(kubeconfig))
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	restConfig, err := config.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("build Kubernetes REST config: %w", err)
	}
	restConfig.UserAgent = os.Getenv("KWS_SERVICE_NAME")
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client: %w", err)
	}

	factory := informers.NewSharedInformerFactoryWithOptions(client, 30*time.Second, informers.WithTweakListOptions(func(options *metav1.ListOptions) {
		options.LabelSelector = "app=inference-service"
	}))
	informer := factory.Core().V1().Pods()
	controller := &podController{clusterName: clusterName, factory: factory, informer: informer, enqueue: enqueue}
	if err := informer.Informer().AddIndexers(cache.Indexers{modelNameIndex: modelNameIndexFunc}); err != nil {
		return nil, fmt.Errorf("add Pod model index: %w", err)
	}
	controller.indexer = informer.Informer().GetIndexer()
	if _, err := informer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: controller.podAdd, UpdateFunc: controller.podUpdate, DeleteFunc: controller.podDelete,
	}); err != nil {
		return nil, fmt.Errorf("add Pod event handler: %w", err)
	}
	return controller, nil
}

func (c *podController) start(ctx context.Context) {
	c.factory.Start(ctx.Done())
}

func (c *podController) waitForCacheSync(ctx context.Context) bool {
	return cache.WaitForNamedCacheSync("inference-instance-discovery-"+c.clusterName, ctx.Done(), c.informer.Informer().HasSynced)
}

func modelNameIndexFunc(object interface{}) ([]string, error) {
	pod, ok := object.(*corev1.Pod)
	if !ok {
		return nil, nil
	}
	if modelName := modelServiceName(pod); modelName != "" {
		return []string{modelName}, nil
	}
	return nil, nil
}

func (c *podController) podAdd(object interface{}) {
	if pod, ok := object.(*corev1.Pod); ok {
		c.enqueue(modelServiceName(pod))
	}
}

func (c *podController) podUpdate(oldObject, newObject interface{}) {
	oldPod, oldOK := oldObject.(*corev1.Pod)
	newPod, newOK := newObject.(*corev1.Pod)
	if !oldOK || !newOK || !podChanged(oldPod, newPod) {
		return
	}
	c.enqueue(modelServiceName(oldPod))
	c.enqueue(modelServiceName(newPod))
}

func (c *podController) podDelete(object interface{}) {
	pod, ok := object.(*corev1.Pod)
	if !ok {
		tombstone, tombstoneOK := object.(cache.DeletedFinalStateUnknown)
		if !tombstoneOK {
			return
		}
		pod, ok = tombstone.Obj.(*corev1.Pod)
	}
	if ok {
		c.enqueue(modelServiceName(pod))
	}
}

func podChanged(oldPod, newPod *corev1.Pod) bool {
	if !reflect.DeepEqual(oldPod.DeletionTimestamp, newPod.DeletionTimestamp) || podReady(oldPod) != podReady(newPod) || !reflect.DeepEqual(oldPod.Labels, newPod.Labels) {
		return true
	}
	oldMetadata, _ := inferenceMetadata(oldPod)
	newMetadata, _ := inferenceMetadata(newPod)
	return !reflect.DeepEqual(oldMetadata, newMetadata)
}

func modelServiceName(pod *corev1.Pod) string {
	if pod.Labels != nil && pod.Labels[modelServiceNameLabel] != "" {
		return pod.Labels[modelServiceNameLabel]
	}
	if len(pod.Spec.Containers) == 0 {
		return ""
	}
	for _, env := range pod.Spec.Containers[0].Env {
		if env.Name == modelServiceNameEnv || env.Name == modelNameEnv {
			return env.Value
		}
	}
	return ""
}

func instanceFromPod(pod *corev1.Pod, portEnvKey string) *Instance {
	modelName := modelServiceName(pod)
	if modelName == "" || pod.UID == "" || pod.Status.PodIP == "" || pod.DeletionTimestamp != nil || !podReady(pod) || pod.Labels[trafficSheddingLabel] == "true" {
		return nil
	}
	metadata, err := inferenceMetadata(pod)
	if err != nil {
		return nil
	}
	port, err := strconv.Atoi(metadata[portEnvKey])
	if err != nil || port < 1 || port > 65535 {
		return nil
	}
	address := fmt.Sprintf("%s:%d", pod.Status.PodIP, port)
	labels := make(map[string]string, len(pod.Labels)+len(metadata)+3)
	for key, value := range pod.Labels {
		labels[key] = value
	}
	labels["address"] = address
	if _, exists := labels[inferencePoolLabel]; !exists {
		labels[inferencePoolLabel] = ""
	}
	if value := pod.Spec.NodeSelector[rdmaDomainKey]; value != "" {
		labels[rdmaDomainKey] = value
	}
	for key, value := range metadata {
		if _, exists := labels[key]; !exists {
			labels[key] = value
		}
	}

	dc := ""
	parts := strings.Split(pod.Spec.NodeName, "-")
	if len(parts) >= 2 {
		dc = parts[1]
	}
	// PodIP 与 Role 在此一次性填好，下游（kvcache）直接读字段，无需每条
	// Kafka 消息都再从 Address 拆 IP、从 Labels 解析角色。
	return &Instance{
		ModelName: modelName,
		Address:   address,
		PodIP:     pod.Status.PodIP,
		Role:      scheduleRoleFromLabels(labels),
		Protocol:  "http",
		Namespace: pod.Namespace,
		Name:      pod.Name,
		PodUID:    string(pod.UID),
		Labels:    labels,
		DC:        dc,
	}
}

func inferenceMetadata(pod *corev1.Pod) (map[string]string, error) {
	metadata := make(map[string]string)
	if raw := pod.Annotations[portsAnnotation]; raw != "" {
		var ports []map[string]string
		if err := json.Unmarshal([]byte(raw), &ports); err != nil {
			return metadata, fmt.Errorf("parse Pod %q ports annotation: %w", pod.Name, err)
		}
		for _, port := range ports {
			metadata[port["name"]] = port["value"]
		}
	}
	if value := pod.Annotations[assignedReplicaAnnotation]; value != "" {
		metadata[assignedReplicaAnnotation] = value
	}
	return metadata, nil
}

func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}
