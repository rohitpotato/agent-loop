package sandbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	labelApp     = "app"
	appName      = "agent-sandbox"
	labelSession = "agent-loop/session"
	daemonPort   = 8080
)

// Kube creates one single-use pod per session (no warm pool yet).
type Kube struct {
	Client         kubernetes.Interface
	Namespace      string
	Image          string
	ServiceAccount string
	Deadline       time.Duration
	Log            *slog.Logger
}

// NewKubeClient uses the in-cluster config, or KUBECONFIG when run outside.
func NewKubeClient() (kubernetes.Interface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("no in-cluster config and no kubeconfig: %w", err)
		}
	}
	return kubernetes.NewForConfig(cfg)
}

func (k *Kube) Acquire(ctx context.Context, sessionID string) (*Box, error) {
	pod, err := k.Client.CoreV1().Pods(k.Namespace).Create(ctx, k.podSpec(sessionID), metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create sandbox pod: %w", err)
	}
	log := k.Log.With("pod", pod.Name, "session", sessionID)
	log.Info("sandbox pod created")

	box, err := k.waitAndBootstrap(ctx, pod.Name, sessionID)
	if err != nil {
		log.Warn("sandbox start failed, deleting pod", "err", err)
		k.delete(context.Background(), pod.Name)
		return nil, err
	}
	log.Info("sandbox ready", "ip", box.IP)
	return box, nil
}

func (k *Kube) waitAndBootstrap(ctx context.Context, name, sessionID string) (*Box, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	var pod *corev1.Pod
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		p, err := k.Client.CoreV1().Pods(k.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		switch p.Status.Phase {
		case corev1.PodFailed, corev1.PodSucceeded:
			return nil, fmt.Errorf("sandbox pod ended before it was ready (phase %s)", p.Status.Phase)
		case corev1.PodRunning:
			if p.Status.PodIP != "" {
				pod = p
			}
		}
		if pod != nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("sandbox pod not running in time: %w", ctx.Err())
		case <-t.C:
		}
	}

	box := newBox(pod.Name, string(pod.UID), pod.Status.PodIP,
		fmt.Sprintf("http://%s:%d", pod.Status.PodIP, daemonPort), newToken())
	if err := box.waitHealthy(ctx); err != nil {
		return nil, err
	}
	if err := box.bootstrap(ctx, sessionID); err != nil {
		return nil, err
	}
	return box, nil
}

func (k *Kube) Release(ctx context.Context, b *Box) error {
	if b == nil {
		return nil
	}
	return k.delete(ctx, b.Name)
}

func (k *Kube) delete(ctx context.Context, name string) error {
	zero := int64(0)
	err := k.Client.CoreV1().Pods(k.Namespace).Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	if err != nil && !isNotFound(err) {
		return err
	}
	return nil
}

// ReapAll deletes every sandbox pod. Run at startup: with one replica, any
// sandbox that exists belongs to a process that is gone.
func (k *Kube) ReapAll(ctx context.Context) (int, error) {
	pods, err := k.Client.CoreV1().Pods(k.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labelApp + "=" + appName})
	if err != nil {
		return 0, err
	}
	for _, p := range pods.Items {
		if err := k.delete(ctx, p.Name); err != nil {
			return 0, err
		}
	}
	return len(pods.Items), nil
}

func (k *Kube) podSpec(sessionID string) *corev1.Pod {
	no, yes := false, true
	uid := int64(10001)
	deadline := int64(k.Deadline.Seconds())
	workspace := resource.MustParse("1Gi")
	tmp := resource.MustParse("256Mi")

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "sbx-",
			Namespace:    k.Namespace,
			Labels:       map[string]string{labelApp: appName, labelSession: sessionID},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName:           k.ServiceAccount,
			AutomountServiceAccountToken: &yes, // kubectl in the sandbox uses it; RBAC is read-only
			RestartPolicy:                corev1.RestartPolicyNever,
			ActiveDeadlineSeconds:        &deadline,
			EnableServiceLinks:           &no,
			NodeSelector:                 map[string]string{"nodeRole": "worker"},
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot:   &yes,
				RunAsUser:      &uid,
				RunAsGroup:     &uid,
				FSGroup:        &uid,
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name:            "sandbox",
				Image:           k.Image,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Ports:           []corev1.ContainerPort{{Name: "exec", ContainerPort: daemonPort}},
				Env: []corev1.EnvVar{
					{Name: "POD_UID", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.uid"}}},
					{Name: "HOME", Value: "/workspace"},
				},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: &no,
					ReadOnlyRootFilesystem:   &yes,
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("50m"),
						corev1.ResourceMemory: resource.MustParse("64Mi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "workspace", MountPath: "/workspace"},
					{Name: "tmp", MountPath: "/tmp"},
				},
			}},
			Volumes: []corev1.Volume{
				{Name: "workspace", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &workspace}}},
				{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &tmp}}},
			},
		},
	}
}
