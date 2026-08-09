package discovery

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

func TestInstanceFromPod(t *testing.T) {
	pod := validPod("pod-a", "10.0.0.1")
	pod.Labels["kept"] = "label"
	pod.Labels[defaultPortEnvKey] = "label-wins"
	pod.Spec.NodeSelector = map[string]string{rdmaDomainKey: "rdma-a"}
	pod.Annotations[assignedReplicaAnnotation] = "3"

	instance := instanceFromPod(pod, defaultPortEnvKey)
	if instance == nil || instance.ModelName != "model-a" || instance.Address != "10.0.0.1:9000" || instance.PodIP != "10.0.0.1" || instance.Role != ScheduleRoleUnspecified || instance.Protocol != "http" || instance.Namespace != "default" || instance.Name != "pod-a" || instance.NamespacedName() != "default/pod-a" || instance.DC != "SH" || instance.DPRank != nil {
		t.Fatalf("instanceFromPod() = %+v", instance)
	}
	wantLabels := map[string]string{
		modelServiceNameLabel:     "model-a",
		"kept":                    "label",
		defaultPortEnvKey:         "label-wins",
		"AUTO_PORT4":              "9001",
		"address":                 "10.0.0.1:9000",
		inferencePoolLabel:        "",
		rdmaDomainKey:             "rdma-a",
		assignedReplicaAnnotation: "3",
	}
	for key, want := range wantLabels {
		if got := instance.Labels[key]; got != want {
			t.Errorf("Labels[%q] = %q, want %q", key, got, want)
		}
	}
	if _, mutated := pod.Labels["address"]; mutated {
		t.Fatal("instanceFromPod mutated Pod labels")
	}

	envPod := validPod("env-pod", "10.0.0.2")
	delete(envPod.Labels, modelServiceNameLabel)
	envPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: modelNameEnv, Value: "env-model"}}
	if got := instanceFromPod(envPod, defaultPortEnvKey); got == nil || got.ModelName != "env-model" {
		t.Fatalf("env model fallback = %+v", got)
	}
	if got := instanceFromPod(envPod, "AUTO_PORT4"); got == nil || got.Address != "10.0.0.2:9001" {
		t.Fatalf("custom port = %+v", got)
	}
	maxPortPod := validPod("max-port", "10.0.0.4")
	maxPortPod.Annotations[portsAnnotation] = `[{"name":"AUTO_PORT3","value":"65535"}]`
	if got := instanceFromPod(maxPortPod, defaultPortEnvKey); got == nil || got.Address != "10.0.0.4:65535" {
		t.Fatalf("maximum port = %+v", got)
	}

	tests := map[string]func(*corev1.Pod){
		"missing UID":        func(p *corev1.Pod) { p.UID = "" },
		"missing IP":         func(p *corev1.Pod) { p.Status.PodIP = "" },
		"terminating":        func(p *corev1.Pod) { now := metav1.Now(); p.DeletionTimestamp = &now },
		"not ready":          func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse },
		"traffic shedding":   func(p *corev1.Pod) { p.Labels[trafficSheddingLabel] = "true" },
		"missing port":       func(p *corev1.Pod) { p.Annotations[portsAnnotation] = `[{"name":"OTHER","value":"9000"}]` },
		"invalid port":       func(p *corev1.Pod) { p.Annotations[portsAnnotation] = `[{"name":"AUTO_PORT3","value":"invalid"}]` },
		"zero port":          func(p *corev1.Pod) { p.Annotations[portsAnnotation] = `[{"name":"AUTO_PORT3","value":"0"}]` },
		"negative port":      func(p *corev1.Pod) { p.Annotations[portsAnnotation] = `[{"name":"AUTO_PORT3","value":"-1"}]` },
		"port too large":     func(p *corev1.Pod) { p.Annotations[portsAnnotation] = `[{"name":"AUTO_PORT3","value":"65536"}]` },
		"invalid annotation": func(p *corev1.Pod) { p.Annotations[portsAnnotation] = `not-json` },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			pod := validPod("pod", "10.0.0.3")
			mutate(pod)
			if got := instanceFromPod(pod, defaultPortEnvKey); got != nil {
				t.Fatalf("instanceFromPod() = %+v, want nil", got)
			}
		})
	}
}

func TestRebuildModelSet(t *testing.T) {
	first := validPod("pod-a", "10.0.0.1")
	second := validPod("pod-a", "10.0.0.1")
	firstIndexer := newTestIndexer(t, first)
	secondIndexer := newTestIndexer(t, second)
	d := &Discovery{
		portEnvKey: defaultPortEnvKey,
		controllers: map[string]*podController{
			"cluster-a": {clusterName: "cluster-a", indexer: firstIndexer},
			"cluster-b": {clusterName: "cluster-b", indexer: secondIndexer},
		},
		instances: make(map[InstanceKey]Instance),
		byModel:   make(map[string]map[InstanceKey]struct{}),
	}
	var removed []InstanceKey
	d.SetInstanceRemovedHandler(func(key InstanceKey) { removed = append(removed, key) })
	if err := d.rebuildModel("model-a"); err != nil {
		t.Fatal(err)
	}
	firstInstance, firstOK := d.GetInstance("cluster-a", string(first.UID))
	secondInstance, secondOK := d.GetInstance("cluster-b", string(second.UID))
	if !firstOK || !secondOK || len(d.instances) != 2 || firstInstance.ClusterName != "cluster-a" || secondInstance.ClusterName != "cluster-b" {
		t.Fatalf("instances = %+v", d.instances)
	}
	listed := d.ListInstances("model-a", "10.0.0.1:9000")
	if len(listed) != 2 {
		t.Fatalf("ListInstances() = %+v", listed)
	}
	listed[0].Labels["mutated"] = "true"
	if instance, _ := d.GetInstance(listed[0].ClusterName, listed[0].PodUID); instance.Labels["mutated"] != "" {
		t.Fatal("ListInstances returned mutable labels")
	}
	if got := d.ListInstances("other-model", ""); len(got) != 0 {
		t.Fatalf("ListInstances(other-model) = %+v", got)
	}
	if err := firstIndexer.Delete(first); err != nil {
		t.Fatal(err)
	}
	if err := d.rebuildModel("model-a"); err != nil {
		t.Fatal(err)
	}
	if _, exists := d.GetInstance("cluster-a", string(first.UID)); exists {
		t.Fatalf("deleted Pod remains: %+v", d.instances)
	}
	if len(removed) != 1 || removed[0] != (InstanceKey{ClusterName: "cluster-a", PodUID: string(first.UID)}) {
		t.Fatalf("removed callbacks = %+v", removed)
	}

	d.excludedDC = "SH"
	if err := d.rebuildModel("model-a"); err != nil {
		t.Fatal(err)
	}
	if len(d.instances) != 0 || len(d.byModel) != 0 {
		t.Fatalf("excluded instances remain: %+v, %+v", d.instances, d.byModel)
	}
	if len(removed) != 2 || removed[1] != (InstanceKey{ClusterName: "cluster-b", PodUID: string(second.UID)}) {
		t.Fatalf("removed callbacks = %+v", removed)
	}
}

func TestPodChanged(t *testing.T) {
	oldPod := validPod("pod", "10.0.0.1")
	if podChanged(oldPod, oldPod.DeepCopy()) {
		t.Fatal("unchanged Pod reported changed")
	}
	newPod := oldPod.DeepCopy()
	newPod.Labels[modelServiceNameLabel] = "model-b"
	if !podChanged(oldPod, newPod) {
		t.Fatal("model label change not detected")
	}
}

func TestInstanceFromPodDerivesRoleFromLabel(t *testing.T) {
	for _, test := range []struct {
		name  string
		label string
		want  ScheduleRole
	}{
		{"missing label defaults to unspecified", "", ScheduleRoleUnspecified},
		{"prefill label maps to prefill role", PrefillInstance, ScheduleRolePrefill},
		{"decode label maps to pd role", DecodeInstance, ScheduleRolePD},
		{"unknown non-empty label maps to pd role", "something-else", ScheduleRolePD},
	} {
		t.Run(test.name, func(t *testing.T) {
			pod := validPod("pod-"+test.name, "10.0.0.9")
			if test.label != "" {
				pod.Labels[InstanceLabel] = test.label
			}
			instance := instanceFromPod(pod, defaultPortEnvKey)
			if instance == nil {
				t.Fatalf("instanceFromPod() = nil")
			}
			if instance.Role != test.want {
				t.Errorf("Role = %v, want %v", instance.Role, test.want)
			}
			if instance.PodIP != "10.0.0.9" {
				t.Errorf("PodIP = %q, want %q", instance.PodIP, "10.0.0.9")
			}
		})
	}
}

func validPod(name, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			UID:         types.UID("uid-" + name),
			Namespace:   "default",
			Labels:      map[string]string{modelServiceNameLabel: "model-a"},
			Annotations: map[string]string{portsAnnotation: `[{"name":"AUTO_PORT3","value":"9000"},{"name":"AUTO_PORT4","value":"9001"}]`},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-SH-zone",
			Containers: []corev1.Container{{Name: "inference"}},
		},
		Status: corev1.PodStatus{
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func newTestIndexer(t *testing.T, pods ...*corev1.Pod) cache.Indexer {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{modelNameIndex: modelNameIndexFunc})
	for _, pod := range pods {
		if err := indexer.Add(pod); err != nil {
			t.Fatal(err)
		}
	}
	return indexer
}
