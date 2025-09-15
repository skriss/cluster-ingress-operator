package gatewayclass

import (
	"context"
	"fmt"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/openshift/cluster-ingress-operator/pkg/operator/controller"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"
)

func (r *reconciler) ensureBootstrapConfigMap(ctx context.Context, gatewayclass *gatewayapiv1.GatewayClass) (bool, *corev1.ConfigMap, error) {
	name := types.NamespacedName{
		Name:      fmt.Sprintf("%s-bootstrap-config", gatewayclass.Name), // TODO length-check
		Namespace: controller.DefaultOperandNamespace,
	}

	have, current, err := r.currentConfigMap(ctx, name)
	if err != nil {
		return false, nil, err
	}

	ownerRef := metav1.OwnerReference{
		APIVersion: gatewayapiv1.SchemeGroupVersion.String(),
		Kind:       "GatewayClass",
		Name:       gatewayclass.Name,
		UID:        gatewayclass.UID,
	}

	desired := desiredBootstrapConfigMap(name, ownerRef)

	switch {
	case !have:
		if err := r.createConfigMap(ctx, desired); err != nil {
			return false, nil, err
		}
		return r.currentConfigMap(ctx, name)
	case have:
		if updated, err := r.updateConfigMap(ctx, current, desired); err != nil {
			return have, current, err
		} else if updated {
			return r.currentConfigMap(ctx, name)
		}
	}
	return true, current, nil
}

func (r *reconciler) ensureBootstrapVolumeConfigMap(ctx context.Context, gatewayclass *gatewayapiv1.GatewayClass) (bool, *corev1.ConfigMap, error) {
	name := types.NamespacedName{
		Name:      fmt.Sprintf("%s-bootstrap-volume", gatewayclass.Name), // TODO length-check
		Namespace: controller.DefaultOperandNamespace,
	}

	have, current, err := r.currentConfigMap(ctx, name)
	if err != nil {
		return false, nil, err
	}

	ownerRef := metav1.OwnerReference{
		APIVersion: gatewayapiv1.SchemeGroupVersion.String(),
		Kind:       "GatewayClass",
		Name:       gatewayclass.Name,
		UID:        gatewayclass.UID,
	}

	desired := desiredBootstrapVolumeConfigMap(name, ownerRef, gatewayclass)

	switch {
	case !have:
		if err := r.createConfigMap(ctx, desired); err != nil {
			return false, nil, err
		}
		return r.currentConfigMap(ctx, name)
	case have:
		if updated, err := r.updateConfigMap(ctx, current, desired); err != nil {
			return have, current, err
		} else if updated {
			return r.currentConfigMap(ctx, name)
		}
	}
	return true, current, nil
}

const bootstrapConfigYAML = `|
overload_manager:
  refresh_interval: 0.25s
  resource_monitors:
  - name: "envoy.resource_monitors.fixed_heap"
    typed_config:
	  "@type": type.googleapis.com/envoy.extensions.resource_monitors.fixed_heap.v3.FixedHeapConfig
	  max_heap_size_bytes: 1073741824
  actions:
  - name: "envoy.overload_actions.shrink_heap"
    triggers:
    - name: "envoy.resource_monitors.fixed_heap"
	  threshold:
	    value: 0.95
  - name: "envoy.overload_actions.stop_accepting_requests"
    triggers:
    - name: "envoy.resource_monitors.fixed_heap"
	  threshold:
	    value: 0.98`

func desiredBootstrapConfigMap(name types.NamespacedName, ownerRef metav1.OwnerReference) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name.Name,
			Namespace:       name.Namespace,
			OwnerReferences: []metav1.OwnerReference{ownerRef},
		},
		Data: map[string]string{
			"custom-bootstrap.yaml": bootstrapConfigYAML,
		},
	}
}

const bootstrapVolumeConfigYAML = `|
spec:
  template:
    spec:
      containers:
      - name: istio-proxy
        env:
        - name: ISTIO_BOOTSTRAP_OVERRIDE
          value: /etc/istio/custom-bootstrap/custom_bootstrap.yaml
        volumeMounts:
        - name: custom-bootstrap-volume
          mountPath: /etc/istio/custom-bootstrap
          readOnly: true
        volumes:
        - name: custom-bootstrap-volume
          configMap:
            name: %s
            defaultMode: 420
            optional: false
`

func desiredBootstrapVolumeConfigMap(name types.NamespacedName, ownerRef metav1.OwnerReference, gatewayclass *gatewayapiv1.GatewayClass) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name.Name,
			Namespace:       name.Namespace,
			OwnerReferences: []metav1.OwnerReference{ownerRef},
			Labels: map[string]string{
				"gateway.istio.io/defaults-for-class": gatewayclass.Name,
			},
		},
		Data: map[string]string{
			"deployment": fmt.Sprintf(bootstrapVolumeConfigYAML, fmt.Sprintf("%s-bootstrap-config", gatewayclass.Name)),
		},
	}
}

func (r *reconciler) currentConfigMap(ctx context.Context, name types.NamespacedName) (bool, *corev1.ConfigMap, error) {
	var configMap corev1.ConfigMap
	if err := r.cache.Get(ctx, name, &configMap); err != nil {
		if errors.IsNotFound(err) {
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("failed to get configmap %s: %w", name, err)
	}
	return true, &configMap, nil
}

func (r *reconciler) createConfigMap(ctx context.Context, configMap *corev1.ConfigMap) error {
	if err := r.client.Create(ctx, configMap); err != nil {
		return fmt.Errorf("failed to create configmap %s/%s: %w", configMap.Namespace, configMap.Name, err)
	}
	log.Info("created configmap", "namespace", configMap.Namespace, "name", configMap.Name)
	return nil
}

// configMapCmpOpts is an array of options for go-cmp to use when comparing bootstrap ConfigMaps.
var configMapCmpOpts = []cmp.Option{
	cmpopts.EquateEmpty(),
}

func (r *reconciler) updateConfigMap(ctx context.Context, current, desired *corev1.ConfigMap) (bool, error) {
	changed, updated := configMapChanged(current, desired)
	if !changed {
		return false, nil
	}

	diff := cmp.Diff(current.Data, updated.Data, configMapCmpOpts...)
	if err := r.client.Update(ctx, updated); err != nil {
		return false, fmt.Errorf("failed to update configmap %s/%s: %w", updated.Namespace, updated.Name, err)
	}
	log.Info("updated configmap", "namespace", updated.Namespace, "name", updated.Name, "diff", diff)
	return true, nil
}

func configMapChanged(current, expected *corev1.ConfigMap) (bool, *corev1.ConfigMap) {
	changed := false

	if !cmp.Equal(current.Data, expected.Data, configMapCmpOpts...) {
		changed = true
	}

	if !cmp.Equal(current.OwnerReferences, expected.OwnerReferences, cmpopts.EquateEmpty()) {
		log.Info("Unexpected ownerReferences, possibly caused by a logic error in this controller or tampering by another entity", "name", current.Name, "ownerReferences", current.OwnerReferences)
		changed = true
	}

	if !changed {
		return false, nil
	}

	updated := current.DeepCopy()
	updated.Data = expected.Data
	updated.OwnerReferences = expected.OwnerReferences

	return true, updated
}
