package k8s

import (
	"context"
	"fmt"
	"time"

	"atlas/pkg/config"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var middlewareGVR = schema.GroupVersionResource{
	Group:    "traefik.containo.us",
	Version:  "v1alpha1",
	Resource: "middlewares",
}

func MiddlewareGVR() schema.GroupVersionResource {
	return middlewareGVR
}

func EnsureMiddleware(ctx context.Context, c *Clients, namespace, id string, verifyURL string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	name := fmt.Sprintf("mw-%s", id)
	mw := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "traefik.containo.us/v1alpha1",
			"kind":       "Middleware",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
				"labels": map[string]interface{}{
					config.ManagedByLabel: config.ManagedByValue,
					config.AtlasIDLabel:   id,
				},
			},
			"spec": map[string]interface{}{
				"forwardAuth": map[string]interface{}{
					"address":               verifyURL,
					"trustForwardHeader":    true,
					"authResponseHeaders":   []string{"X-Forwarded-User"},
					"authRequestHeaders":    []string{"Authorization", "X-Forwarded-User"},
					"tls": map[string]interface{}{
						"insecureSkipVerify": false,
					},
				},
			},
		},
	}

	_, err := c.Dynamic.Resource(middlewareGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		_, err = c.Dynamic.Resource(middlewareGVR).Namespace(namespace).Update(ctx, mw, metav1.UpdateOptions{})
		return err
	}

	_, err = c.Dynamic.Resource(middlewareGVR).Namespace(namespace).Create(ctx, mw, metav1.CreateOptions{})
	return err
}

func BuildIngressForSandbox(id, host string, withMiddleware bool) *networkingv1.Ingress {
	ingName := fmt.Sprintf("ing-%s", id)
	pathType := networkingv1.PathTypePrefix
	className := "traefik"
	ing := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ingName,
			Namespace: config.Namespace,
			Labels: map[string]string{
				config.ManagedByLabel: config.ManagedByValue,
				config.AtlasIDLabel:   id,
			},
			Annotations: map[string]string{
				"kubernetes.io/ingress.class": "traefik",
			},
		},
		Spec: networkingv1.IngressSpec{
			IngressClassName: &className,
			Rules: []networkingv1.IngressRule{
				{
					Host: host,
					IngressRuleValue: networkingv1.IngressRuleValue{
						HTTP: &networkingv1.HTTPIngressRuleValue{
							Paths: []networkingv1.HTTPIngressPath{
								{
									Path:     "/",
									PathType: &pathType,
									Backend: networkingv1.IngressBackend{
										Service: &networkingv1.IngressServiceBackend{
											Name: fmt.Sprintf("svc-%s", id),
											Port: networkingv1.ServiceBackendPort{
												Number: config.DefaultPort,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	if withMiddleware {
		ing.ObjectMeta.Annotations["traefik.ingress.kubernetes.io/router.middlewares"] = fmt.Sprintf("%s-mw-%s@kubernetescrd", config.Namespace, id)
	}
	return ing
}

func EnsureIngress(ctx context.Context, c *Clients, ing *networkingv1.Ingress) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	existing, err := c.Clientset.NetworkingV1().Ingresses(ing.Namespace).Get(ctx, ing.Name, metav1.GetOptions{})
	if err == nil {
		ing.ResourceVersion = existing.ResourceVersion
		_, err = c.Clientset.NetworkingV1().Ingresses(ing.Namespace).Update(ctx, ing, metav1.UpdateOptions{})
		return err
	}

	_, err = c.Clientset.NetworkingV1().Ingresses(ing.Namespace).Create(ctx, ing, metav1.CreateOptions{})
	return err
}

func AddRuleToIngress(ing *networkingv1.Ingress, host string, service string, port int32) {
	pathType := networkingv1.PathTypePrefix
	for i := range ing.Spec.Rules {
		if ing.Spec.Rules[i].Host == host {
			return
		}
	}

	ing.Spec.Rules = append(ing.Spec.Rules, networkingv1.IngressRule{
		Host: host,
		IngressRuleValue: networkingv1.IngressRuleValue{
			HTTP: &networkingv1.HTTPIngressRuleValue{
				Paths: []networkingv1.HTTPIngressPath{
					{
						Path:     "/",
						PathType: &pathType,
						Backend: networkingv1.IngressBackend{
							Service: &networkingv1.IngressServiceBackend{
								Name: service,
								Port: networkingv1.ServiceBackendPort{
									Number: port,
								},
							},
						},
					},
				},
			},
		},
	})
}
