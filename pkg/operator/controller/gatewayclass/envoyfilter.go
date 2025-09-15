package gatewayclass

import (
	"context"
	"fmt"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/openshift/cluster-ingress-operator/pkg/operator/controller"
	"google.golang.org/protobuf/types/known/structpb"
	istionetworkingapi "istio.io/api/networking/v1alpha3"
	v1beta1 "istio.io/api/type/v1beta1"
	istionetworking "istio.io/client-go/pkg/apis/networking/v1alpha3"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"
)

func (r *reconciler) ensureEnvoyFilter(ctx context.Context, gatewayclass *gatewayapiv1.GatewayClass) (bool, *istionetworking.EnvoyFilter, error) {
	name := types.NamespacedName{
		Name:      fmt.Sprintf("%s-edge-config", gatewayclass.Name), // TODO length-check
		Namespace: controller.DefaultOperandNamespace,
	}

	have, current, err := r.currentEnvoyFilter(ctx, name)
	if err != nil {
		return false, nil, err
	}

	ownerRef := metav1.OwnerReference{
		APIVersion: gatewayapiv1.SchemeGroupVersion.String(),
		Kind:       "GatewayClass",
		Name:       gatewayclass.Name,
		UID:        gatewayclass.UID,
	}

	desired, err := desiredEnvoyFilter(name, ownerRef, gatewayclass)
	if err != nil {
		return false, nil, err
	}

	switch {
	case !have:
		if err := r.createEnvoyFilter(ctx, desired); err != nil {
			return false, nil, err
		}
		return r.currentEnvoyFilter(ctx, name)
	case have:
		if updated, err := r.updateEnvoyFilter(ctx, current, desired); err != nil {
			return have, current, err
		} else if updated {
			return r.currentEnvoyFilter(ctx, name)
		}
	}
	return true, current, nil
}

func desiredEnvoyFilter(name types.NamespacedName, ownerRef metav1.OwnerReference, gatewayclass *gatewayapiv1.GatewayClass) (*istionetworking.EnvoyFilter, error) {
	listenerPatch, err := structpb.NewStruct(map[string]any{
		"per_connection_buffer_limit_bytes": 32768,
	})
	if err != nil {
		return nil, fmt.Errorf("error generating listener patch: %w", err)
	}

	clusterPatch, err := structpb.NewStruct(map[string]any{
		"per_connection_buffer_limit_bytes": 32768,
		"common_http_protocol_options": map[string]any{
			"max_connection_duration": "3600s",
			"max_stream_duration":     "300s",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("error generating cluster patch: %w", err)
	}
	hcmPatch, err := structpb.NewStruct(map[string]any{
		"name": "envoy.filters.network.http_connection_manager",
		"typed_config": map[string]any{
			"@type":                   "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
			"request_timeout":         "300s",
			"request_headers_timeout": "60s",
			"common_http_protocol_options": map[string]any{
				"max_connection_duration":         "3600s",
				"max_stream_duration":             "300s",
				"headers_with_underscores_action": "REJECT_REQUEST",
			},
			"http2_protocol_options": map[string]any{
				"max_concurrent_streams":         100,
				"initial_stream_window_size":     65536,
				"initial_connection_window_size": 1048576,
			},
			"merge_slashes": true,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("error generating http connection manager patch: %w", err)
	}

	return &istionetworking.EnvoyFilter{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name.Name,
			Namespace:       name.Namespace,
			OwnerReferences: []metav1.OwnerReference{ownerRef},
		},
		Spec: istionetworkingapi.EnvoyFilter{
			TargetRefs: []*v1beta1.PolicyTargetReference{
				{
					Group: gatewayapiv1.GroupName,
					Kind:  "GatewayClass",
					Name:  gatewayclass.Name,
				},
			},
			ConfigPatches: []*istionetworkingapi.EnvoyFilter_EnvoyConfigObjectPatch{
				{
					ApplyTo: istionetworkingapi.EnvoyFilter_LISTENER,
					Match: &istionetworkingapi.EnvoyFilter_EnvoyConfigObjectMatch{
						Context: istionetworkingapi.EnvoyFilter_GATEWAY,
					},
					Patch: &istionetworkingapi.EnvoyFilter_Patch{
						Operation: istionetworkingapi.EnvoyFilter_Patch_MERGE,
						Value:     listenerPatch,
					},
				},
				{
					ApplyTo: istionetworkingapi.EnvoyFilter_CLUSTER,
					Match: &istionetworkingapi.EnvoyFilter_EnvoyConfigObjectMatch{
						Context: istionetworkingapi.EnvoyFilter_GATEWAY,
					},
					Patch: &istionetworkingapi.EnvoyFilter_Patch{
						Operation: istionetworkingapi.EnvoyFilter_Patch_MERGE,
						Value:     clusterPatch,
					},
				},
				{
					ApplyTo: istionetworkingapi.EnvoyFilter_NETWORK_FILTER,
					Match: &istionetworkingapi.EnvoyFilter_EnvoyConfigObjectMatch{
						Context: istionetworkingapi.EnvoyFilter_GATEWAY,
						ObjectTypes: &istionetworkingapi.EnvoyFilter_EnvoyConfigObjectMatch_Listener{
							Listener: &istionetworkingapi.EnvoyFilter_ListenerMatch{
								FilterChain: &istionetworkingapi.EnvoyFilter_ListenerMatch_FilterChainMatch{
									Filter: &istionetworkingapi.EnvoyFilter_ListenerMatch_FilterMatch{
										Name: "envoy.filters.network.http_connection_manager",
									},
								},
							},
						},
					},
					Patch: &istionetworkingapi.EnvoyFilter_Patch{
						Operation: istionetworkingapi.EnvoyFilter_Patch_MERGE,
						Value:     hcmPatch,
					},
				},
			},
		},
	}, nil
}

func (r *reconciler) currentEnvoyFilter(ctx context.Context, name types.NamespacedName) (bool, *istionetworking.EnvoyFilter, error) {
	var envoyFilter istionetworking.EnvoyFilter
	if err := r.cache.Get(ctx, name, &envoyFilter); err != nil {
		if errors.IsNotFound(err) {
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("failed to get envoyfilter %s: %w", name, err)
	}
	return true, &envoyFilter, nil
}

func (r *reconciler) createEnvoyFilter(ctx context.Context, envoyFilter *istionetworking.EnvoyFilter) error {
	if err := r.client.Create(ctx, envoyFilter); err != nil {
		return fmt.Errorf("failed to create envoyfilter %s/%s: %w", envoyFilter.Namespace, envoyFilter.Name, err)
	}
	log.Info("created envoyfilter", "namespace", envoyFilter.Namespace, "name", envoyFilter.Name)
	return nil
}

// envoyFilterCmpOpts is an array of options for go-cmp to use when comparing EnvoyFilter
// CRs.
var envoyFilterCmpOpts = []cmp.Option{
	cmpopts.EquateEmpty(),
}

func (r *reconciler) updateEnvoyFilter(ctx context.Context, current, desired *istionetworking.EnvoyFilter) (bool, error) {
	changed, updated := envoyFilterChanged(current, desired)
	if !changed {
		return false, nil
	}

	diff := cmp.Diff(current.Spec, updated.Spec, envoyFilterCmpOpts...)
	if err := r.client.Update(ctx, updated); err != nil {
		return false, fmt.Errorf("failed to update envoyfilter %s/%s: %w", updated.Namespace, updated.Name, err)
	}
	log.Info("updated envoyfilter", "namespace", updated.Namespace, "name", updated.Name, "diff", diff)
	return true, nil
}

func envoyFilterChanged(current, expected *istionetworking.EnvoyFilter) (bool, *istionetworking.EnvoyFilter) {
	changed := false

	if !cmp.Equal(current.Spec, expected.Spec, envoyFilterCmpOpts...) {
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
	updated.Spec = expected.Spec
	updated.OwnerReferences = expected.OwnerReferences

	return true, updated
}
