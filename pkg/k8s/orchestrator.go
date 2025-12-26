package k8s

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"atlas/pkg/api"
	"atlas/pkg/config"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
)

type Orchestrator struct {
	clients *Clients
	logger  *slog.Logger
}

func NewOrchestrator(clients *Clients, logger *slog.Logger) *Orchestrator {
	return &Orchestrator{clients: clients, logger: logger}
}

func toEnvVars(env map[string]string) []corev1.EnvVar {
	if len(env) == 0 {
		return nil
	}
	var out []corev1.EnvVar
	for k, v := range env {
		out = append(out, corev1.EnvVar{Name: k, Value: v})
	}
	return out
}

func (o *Orchestrator) CreateSandbox(ctx context.Context, req api.SandboxRequest) (string, error) {
	if req.ID == "" || req.Image == "" {
		return "", fmt.Errorf("id and image are required")
	}

	o.logger.Info("creating sandbox",
		slog.String("id", req.ID),
		slog.String("image", req.Image),
		slog.String("namespace", config.Namespace),
	)

	hostID := req.ID
	if !strings.HasPrefix(hostID, "ws-") {
		hostID = fmt.Sprintf("ws-%s", hostID)
	}
	host := fmt.Sprintf("%s.%s", hostID, config.BaseDomain)

	labels := map[string]string{
		config.ManagedByLabel: config.ManagedByValue,
		config.AtlasIDLabel:   req.ID,
	}

	deployName := fmt.Sprintf("dep-%s", req.ID)
	o.logger.Info("checking if deployment exists",
		slog.String("deployment", deployName),
	)

	ctxCheck, cancelCheck := context.WithTimeout(ctx, 5*time.Second)
	defer cancelCheck()
	_, err := o.clients.Clientset.AppsV1().Deployments(config.Namespace).Get(ctxCheck, deployName, metav1.GetOptions{})
	if err == nil {
		o.logger.Info("deployment already exists",
			slog.String("id", req.ID),
			slog.String("host", host),
		)
		return host, nil
	}
	if !apierrors.IsNotFound(err) {
		o.logger.Error("failed to check deployment",
			slog.String("id", req.ID),
			slog.Any("error", err),
		)
		return "", fmt.Errorf("check deployment: %w", err)
	}

	o.logger.Info("deployment not found, creating new resources",
		slog.String("id", req.ID),
	)

	replicas := int32(1)
	readOnlyRootFS := false
	tcpProto := corev1.ProtocolTCP
	udpProto := corev1.ProtocolUDP
	httpPort := intstr.FromInt(config.DefaultPort)
	dnsPort := intstr.FromInt(53)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      deployName,
			Namespace: config.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: labels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:            "app",
							Image:           req.Image,
							ImagePullPolicy: corev1.PullAlways,
							Ports: []corev1.ContainerPort{
								{ContainerPort: config.DefaultPort},
							},
							Env: toEnvVars(req.Env),
							SecurityContext: &corev1.SecurityContext{
								ReadOnlyRootFilesystem: &readOnlyRootFS,
							},
							Resources: corev1.ResourceRequirements{
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("500m"),
									corev1.ResourceMemory: resource.MustParse("512Mi"),
								},
							},
						},
					},
				},
			},
		},
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("svc-%s", req.ID),
			Namespace: config.Namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Port:       config.DefaultPort,
					TargetPort: intstr.FromInt(config.DefaultPort),
				},
			},
		},
	}

	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("np-%s", req.ID),
			Namespace: config.Namespace,
			Labels:    labels,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: labels,
			},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeIngress,
				networkingv1.PolicyTypeEgress,
			},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{
					From: []networkingv1.NetworkPolicyPeer{
						{
							NamespaceSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"kubernetes.io/metadata.name": "kube-system",
								},
							},
							PodSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"app.kubernetes.io/name": "traefik",
								},
							},
						},
					},
					Ports: []networkingv1.NetworkPolicyPort{
						{
							Protocol: &tcpProto,
							Port:     &httpPort,
						},
					},
				},
			},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{
					To: []networkingv1.NetworkPolicyPeer{
						{
							NamespaceSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"kubernetes.io/metadata.name": "kube-system",
								},
							},
							PodSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"app.kubernetes.io/name": "traefik",
								},
							},
						},
					},
				},
				{
					To: []networkingv1.NetworkPolicyPeer{
						{
							NamespaceSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"kubernetes.io/metadata.name": "kube-system",
								},
							},
							PodSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"k8s-app": "kube-dns",
								},
							},
						},
					},
					Ports: []networkingv1.NetworkPolicyPort{
						{
							Protocol: &udpProto,
							Port:     &dnsPort,
						},
						{
							Protocol: &tcpProto,
							Port:     &dnsPort,
						},
					},
				},
				{
					To: []networkingv1.NetworkPolicyPeer{
						{
							IPBlock: &networkingv1.IPBlock{
								CIDR: "0.0.0.0/0",
								Except: []string{
									"10.0.0.0/8",
									"172.16.0.0/12",
									"192.168.0.0/16",
								},
							},
						},
					},
				},
			},
		},
	}

	ctxCreate, cancelCreate := context.WithTimeout(ctx, 5*time.Second)
	defer cancelCreate()

	o.logger.Info("creating deployment",
		slog.String("deployment", deployName),
		slog.String("image", req.Image),
	)
	if _, err := o.clients.Clientset.AppsV1().Deployments(config.Namespace).Create(ctxCreate, dep, metav1.CreateOptions{}); err != nil {
		o.logger.Error("failed to create deployment",
			slog.String("deployment", deployName),
			slog.Any("error", err),
		)
		return "", fmt.Errorf("create deployment: %w", err)
	}
	o.logger.Info("deployment created successfully",
		slog.String("deployment", deployName),
	)

	svcName := fmt.Sprintf("svc-%s", req.ID)
	o.logger.Info("creating service",
		slog.String("service", svcName),
	)
	if _, err := o.clients.Clientset.CoreV1().Services(config.Namespace).Create(ctxCreate, svc, metav1.CreateOptions{}); err != nil {
		o.logger.Error("failed to create service",
			slog.String("service", svcName),
			slog.Any("error", err),
		)
		return "", fmt.Errorf("create service: %w", err)
	}
	o.logger.Info("service created successfully",
		slog.String("service", svcName),
	)

	npName := fmt.Sprintf("np-%s", req.ID)
	o.logger.Info("creating network policy",
		slog.String("networkpolicy", npName),
	)
	if _, err := o.clients.Clientset.NetworkingV1().NetworkPolicies(config.Namespace).Create(ctxCreate, np, metav1.CreateOptions{}); err != nil {
		o.logger.Error("failed to create network policy",
			slog.String("networkpolicy", npName),
			slog.Any("error", err),
		)
		return "", fmt.Errorf("create networkpolicy: %w", err)
	}
	o.logger.Info("network policy created successfully",
		slog.String("networkpolicy", npName),
	)

	o.logger.Info("setting up ingress",
		slog.String("host", host),
		slog.Bool("auth_enabled", req.AuthConfig != nil && req.AuthConfig.Enabled),
	)
	if req.AuthConfig != nil && req.AuthConfig.Enabled {
		o.logger.Info("creating auth middleware",
			slog.String("id", req.ID),
			slog.String("verify_url", req.AuthConfig.VerifyURL),
		)
		if err := EnsureMiddleware(ctx, o.clients, config.Namespace, req.ID, req.AuthConfig.VerifyURL); err != nil {
			o.logger.Error("failed to create auth middleware",
				slog.String("id", req.ID),
				slog.Any("error", err),
			)
			return "", fmt.Errorf("ensure middleware: %w", err)
		}
		o.logger.Info("auth middleware created successfully",
			slog.String("id", req.ID),
		)
	}
	ing := BuildIngressForSandbox(req.ID, host, req.AuthConfig != nil && req.AuthConfig.Enabled)
	if err := EnsureIngress(ctx, o.clients, ing); err != nil {
		o.logger.Error("failed to create ingress",
			slog.String("id", req.ID),
			slog.Any("error", err),
		)
		return "", fmt.Errorf("ensure ingress: %w", err)
	}

	o.logger.Info("sandbox created successfully",
		slog.String("id", req.ID),
		slog.String("host", host),
		slog.String("image", req.Image),
	)

	return host, nil
}

func (o *Orchestrator) DeleteSandbox(ctx context.Context, id string) error {
	if id == "" {
		return fmt.Errorf("id required")
	}

	o.logger.Info("deleting sandbox",
		slog.String("id", id),
		slog.String("namespace", config.Namespace),
	)

	name := metav1.DeleteOptions{}
	ctxDel, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resources := []struct {
		name     string
		delegate func() error
	}{
		{"ingress", func() error {
			return o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Delete(ctxDel, fmt.Sprintf("ing-%s", id), name)
		}},
		{"public ingress", func() error {
			return o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Delete(ctxDel, fmt.Sprintf("ing-%s-pub", id), name)
		}},
		{"middleware", func() error {
			return o.clients.Dynamic.Resource(middlewareGVR).Namespace(config.Namespace).Delete(ctxDel, fmt.Sprintf("mw-%s", id), name)
		}},
		{"network policy", func() error {
			return o.clients.Clientset.NetworkingV1().NetworkPolicies(config.Namespace).Delete(ctxDel, fmt.Sprintf("np-%s", id), name)
		}},
		{"service", func() error {
			return o.clients.Clientset.CoreV1().Services(config.Namespace).Delete(ctxDel, fmt.Sprintf("svc-%s", id), name)
		}},
		{"deployment", func() error {
			return o.clients.Clientset.AppsV1().Deployments(config.Namespace).Delete(ctxDel, fmt.Sprintf("dep-%s", id), name)
		}},
	}

	for _, resource := range resources {
		if err := resource.delegate(); err != nil && !apierrors.IsNotFound(err) {
			o.logger.Error("failed to delete resource",
				slog.String("id", id),
				slog.String("resource", resource.name),
				slog.Any("error", err),
			)
		} else {
			o.logger.Info("deleted resource",
				slog.String("id", id),
				slog.String("resource", resource.name),
			)
		}
	}

	o.logger.Info("sandbox deleted successfully",
		slog.String("id", id),
	)

	return nil
}

func (o *Orchestrator) AddPort(ctx context.Context, id string, req api.PortRequest) (string, error) {
	if id == "" || req.Port == 0 {
		return "", fmt.Errorf("id and port required")
	}

	svcName := fmt.Sprintf("svc-%s", id)
	ingName := fmt.Sprintf("ing-%s", id)
	ctxOp, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	svc, err := o.clients.Clientset.CoreV1().Services(config.Namespace).Get(ctxOp, svcName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get service: %w", err)
	}

	portExists := false
	for i := range svc.Spec.Ports {
		if svc.Spec.Ports[i].Port == int32(req.Port) {
			portExists = true
			break
		}
	}
	if !portExists {
		svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{
			Name:       fmt.Sprintf("p-%d", req.Port),
			Port:       int32(req.Port),
			TargetPort: intstr.FromInt(req.Port),
		})
		if _, err := o.clients.Clientset.CoreV1().Services(config.Namespace).Update(ctxOp, svc, metav1.UpdateOptions{}); err != nil {
			return "", fmt.Errorf("update service: %w", err)
		}
	}

	ing, err := o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Get(ctxOp, ingName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get ingress: %w", err)
	}

	host := fmt.Sprintf("%d-%s.%s", req.Port, id, config.BaseDomain)
	AddRuleToIngress(ing, host, svcName, int32(req.Port))
	if _, err := o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Update(ctxOp, ing, metav1.UpdateOptions{}); err != nil {
		return "", fmt.Errorf("update ingress: %w", err)
	}

	if req.Public {
		pubName := fmt.Sprintf("ing-%s-pub", id)
		pubIng, err := o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Get(ctxOp, pubName, metav1.GetOptions{})
		if err != nil {
			pubIng = BuildIngressForSandbox(id, host, false)
			pubIng.Name = pubName
			pubIng.Spec.Rules = nil
		}
		AddRuleToIngress(pubIng, host, svcName, int32(req.Port))
		pubIng.ObjectMeta.Annotations["traefik.ingress.kubernetes.io/router.middlewares"] = ""
		if pubIng.ResourceVersion == "" {
			if _, err := o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Create(ctxOp, pubIng, metav1.CreateOptions{}); err != nil {
				return "", fmt.Errorf("create public ingress: %w", err)
			}
		} else {
			if _, err := o.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Update(ctxOp, pubIng, metav1.UpdateOptions{}); err != nil {
				return "", fmt.Errorf("update public ingress: %w", err)
			}
		}
	}

	return host, nil
}

func (o *Orchestrator) RunJob(ctx context.Context, req api.JobRequest) (string, error) {
	if req.Name == "" || req.Image == "" {
		return "", fmt.Errorf("name and image required")
	}

	jobName := fmt.Sprintf("job-%s", req.Name)
	cmName := ""
	cmCreated := false
	labels := map[string]string{
		config.ManagedByLabel: config.ManagedByValue,
		"job-name":            jobName,
	}

	var volumeMounts []corev1.VolumeMount
	var volumes []corev1.Volume
	if req.Code != "" {
		cmName = fmt.Sprintf("cm-%s", req.Name)
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: config.Namespace,
				Labels:    labels,
			},
			Data: map[string]string{
				"code": req.Code,
			},
		}
		ctxCM, cancelCM := context.WithTimeout(ctx, 5*time.Second)
		defer cancelCM()
		if _, err := o.clients.Clientset.CoreV1().ConfigMaps(config.Namespace).Create(ctxCM, cm, metav1.CreateOptions{}); err != nil {
			return "", fmt.Errorf("create configmap: %w", err)
		}
		volumes = append(volumes, corev1.Volume{
			Name: "code",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: cmName},
				},
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "code",
			MountPath: "/workspace",
		})
		cmCreated = true
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: config.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						config.ManagedByLabel: config.ManagedByValue,
						"job-name":            jobName,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:         "runner",
							Image:        req.Image,
							Command:      req.Command,
							Args:         req.Args,
							VolumeMounts: volumeMounts,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}

	jobCreated := false
	defer func() {
		ctxDel, cancelDel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelDel()
		if jobCreated {
			_ = o.clients.Clientset.BatchV1().Jobs(config.Namespace).Delete(ctxDel, jobName, metav1.DeleteOptions{})
		}
		if cmCreated && cmName != "" {
			_ = o.clients.Clientset.CoreV1().ConfigMaps(config.Namespace).Delete(ctxDel, cmName, metav1.DeleteOptions{})
		}
	}()

	ctxJobCreate, cancelCreate := context.WithTimeout(ctx, 10*time.Second)
	defer cancelCreate()
	createdJob, err := o.clients.Clientset.BatchV1().Jobs(config.Namespace).Create(ctxJobCreate, job, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		ctxDel, cancelDel := context.WithTimeout(ctx, 5*time.Second)
		_ = o.clients.Clientset.BatchV1().Jobs(config.Namespace).Delete(ctxDel, jobName, metav1.DeleteOptions{})
		cancelDel()
		createdJob, err = o.clients.Clientset.BatchV1().Jobs(config.Namespace).Create(ctxJobCreate, job, metav1.CreateOptions{})
	}
	if err != nil {
		return "", fmt.Errorf("create job: %w", err)
	}
	job = createdJob
	jobCreated = true

	jobTimeout := 5 * time.Minute
	ctxWatch, cancelWatch := context.WithTimeout(ctx, jobTimeout)
	defer cancelWatch()
	watcher, err := o.clients.Clientset.BatchV1().Jobs(config.Namespace).Watch(ctxWatch, metav1.ListOptions{
		FieldSelector:   fmt.Sprintf("metadata.name=%s", job.Name),
		ResourceVersion: job.ResourceVersion,
	})
	if err != nil {
		return "", fmt.Errorf("watch job: %w", err)
	}

	var succeeded bool
	var failed bool
loop:
	for event := range watcher.ResultChan() {
		j, ok := event.Object.(*batchv1.Job)
		if !ok {
			continue
		}
		for _, c := range j.Status.Conditions {
			if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
				succeeded = true
				break loop
			}
			if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
				failed = true
				break loop
			}
		}
	}
	watcher.Stop()

	if !succeeded && !failed {
		return "", fmt.Errorf("job timed out after %v", jobTimeout)
	}

	ctxPods, cancelPods := context.WithTimeout(ctx, 5*time.Second)
	defer cancelPods()
	pods, err := o.clients.Clientset.CoreV1().Pods(config.Namespace).List(ctxPods, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("job-name=%s", jobName),
	})
	if err != nil {
		return "", fmt.Errorf("list job pods: %w", err)
	}
	if len(pods.Items) == 0 {
		return "", fmt.Errorf("no pods found for job %s", jobName)
	}
	podName := pods.Items[0].Name
	logCtx, cancelLogs := context.WithTimeout(ctx, 5*time.Second)
	defer cancelLogs()
	logReq := o.clients.Clientset.CoreV1().Pods(config.Namespace).GetLogs(podName, &corev1.PodLogOptions{})
	logStream, err := logReq.Stream(logCtx)
	if err != nil {
		return "", fmt.Errorf("stream logs: %w", err)
	}
	defer logStream.Close()
	logs, err := io.ReadAll(logStream)
	if err != nil {
		return "", fmt.Errorf("read logs: %w", err)
	}

	if !succeeded {
		return string(logs), fmt.Errorf("job failed")
	}
	return string(logs), nil
}

func (o *Orchestrator) ExecCommand(ctx context.Context, id string, cmd []string) (string, string, error) {
	if id == "" || len(cmd) == 0 {
		return "", "", fmt.Errorf("id and command required")
	}

	ctxList, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pods, err := o.clients.Clientset.CoreV1().Pods(config.Namespace).List(ctxList, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s,%s=%s", config.ManagedByLabel, config.ManagedByValue, config.AtlasIDLabel, id),
	})
	if err != nil {
		return "", "", fmt.Errorf("list pods: %w", err)
	}
	if len(pods.Items) == 0 {
		return "", "", fmt.Errorf("no pods found for sandbox %s", id)
	}
	podName := pods.Items[0].Name

	req := o.clients.Clientset.CoreV1().RESTClient().Post().
		Namespace(config.Namespace).
		Resource("pods").
		Name(podName).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: "app",
			Command:   cmd,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(o.clients.RestConfig, "POST", req.URL())
	if err != nil {
		return "", "", fmt.Errorf("new executor: %w", err)
	}

	var stdout, stderr bytes.Buffer
	if err := exec.Stream(remotecommand.StreamOptions{
		Stdout: &stdout,
		Stderr: &stderr,
	}); err != nil {
		return stdout.String(), stderr.String(), fmt.Errorf("exec stream: %w", err)
	}
	return stdout.String(), stderr.String(), nil
}
