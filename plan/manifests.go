package plan

import (
	"sort"
	"strings"
	"unicode/utf8"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Olian04/foray/config"
)

// Label and annotation keys. The prefix is part of the on-cluster contract:
// runs are found by these labels, so changing it orphans existing runs.
const (
	LabelPrefix      = "foray.olian.me/"
	LabelRunID       = LabelPrefix + "run-id"
	LabelLaunchID    = LabelPrefix + "launch-id"
	AnnotationDeploy = LabelPrefix + "deployer"
	AnnotationScript = LabelPrefix + "script"
	AnnotationSHA    = LabelPrefix + "script-sha256"
	AnnotationTarget = LabelPrefix + "target"
	LabelManagedBy   = "app.kubernetes.io/managed-by"
	ManagedByValue   = "foray"
	scriptMountDir   = "/foray"
	runAsID          = 65532
	containerName    = "script"
	resultPath       = "/dev/termination-log"
)

// Manifests are the objects a run creates. Owner references are NOT set here:
// they need the Job's UID, which exists only after the Job is created. Launch
// sets them on every object except the Job itself. Secret carries no data;
// values are filled in at launch.
type Manifests struct {
	Job            *batchv1.Job           `json:"job"`
	ConfigMap      *corev1.ConfigMap      `json:"configMap"`
	Secret         *corev1.Secret         `json:"secret,omitempty"`
	ServiceAccount *corev1.ServiceAccount `json:"serviceAccount,omitempty"`
	Role           *rbacv1.Role           `json:"role,omitempty"`
	RoleBinding    *rbacv1.RoleBinding    `json:"roleBinding,omitempty"`
}

type manifestInput struct {
	launchID  string
	deployer  string
	script    ScriptInfo
	source    []byte
	run       RunPlan
	runtime   config.Runtime
	resources *corev1.ResourceRequirements
}

func buildManifests(in manifestInput) Manifests {
	run := in.run
	name := ObjectName(run.RunID)
	ns := run.Namespace

	labels := map[string]string{
		LabelManagedBy: ManagedByValue,
		LabelRunID:     run.RunID,
		LabelLaunchID:  in.launchID,
	}
	annotations := map[string]string{
		AnnotationScript: in.script.Name,
		AnnotationSHA:    in.script.SHA256,
		AnnotationTarget: run.Target,
	}
	if in.deployer != "" {
		annotations[AnnotationDeploy] = in.deployer
	}
	meta := func() metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: ns, Labels: copyMap(labels), Annotations: copyMap(annotations)}
	}

	// The script is mounted read-only; its ConfigMap key is a sanitized file name.
	key := badKeyChars.ReplaceAllString(in.script.Name, "_")
	if key == "" || key == "." || key == ".." {
		key = "script"
	}
	scriptPath := scriptMountDir + "/" + key

	var m Manifests
	m.ConfigMap = &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: meta(),
	}
	// Text scripts go in Data so a dry run shows readable code; anything that
	// is not valid UTF-8 must use BinaryData.
	if utf8.Valid(in.source) {
		m.ConfigMap.Data = map[string]string{key: string(in.source)}
	} else {
		m.ConfigMap.BinaryData = map[string][]byte{key: in.source}
	}

	env := []corev1.EnvVar{
		{Name: "HOME", Value: "/tmp"},
		{Name: "FORAY_RUN_ID", Value: run.RunID},
		{Name: "FORAY_LAUNCH_ID", Value: in.launchID},
		{Name: "FORAY_TARGET", Value: run.Target},
		{Name: "FORAY_RESULT_PATH", Value: resultPath},
	}
	paramNames := make([]string, 0, len(run.Params))
	for n := range run.Params {
		paramNames = append(paramNames, n)
	}
	sort.Strings(paramNames)
	for _, n := range paramNames {
		env = append(env, corev1.EnvVar{Name: "FORAY_PARAM_" + strings.ToUpper(n), Value: run.Params[n]})
	}
	if len(run.Secrets) > 0 {
		m.Secret = &corev1.Secret{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
			ObjectMeta: meta(),
			Type:       corev1.SecretTypeOpaque,
		}
		for _, s := range run.Secrets {
			env = append(env, corev1.EnvVar{Name: s.Env, ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: s.Env},
			}})
		}
	}

	command := make([]string, len(in.runtime.Command))
	for i, a := range in.runtime.Command {
		command[i] = strings.ReplaceAll(a, config.ScriptPlaceholder, scriptPath)
	}

	resources := defaultResources()
	if in.resources != nil {
		resources = *in.resources
	}

	needsAPI := len(run.Permissions) > 0
	pod := corev1.PodSpec{
		RestartPolicy:                corev1.RestartPolicyNever,
		AutomountServiceAccountToken: boolPtr(needsAPI),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:   boolPtr(true),
			RunAsUser:      int64Ptr(runAsID),
			RunAsGroup:     int64Ptr(runAsID),
			FSGroup:        int64Ptr(runAsID),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Containers: []corev1.Container{{
			Name:                     containerName,
			Image:                    run.Image,
			Command:                  command,
			WorkingDir:               "/tmp",
			Env:                      env,
			Resources:                resources,
			TerminationMessagePath:   resultPath,
			TerminationMessagePolicy: corev1.TerminationMessageReadFile,
			SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: boolPtr(false),
				ReadOnlyRootFilesystem:   boolPtr(true),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "script", MountPath: scriptMountDir, ReadOnly: true},
				{Name: "tmp", MountPath: "/tmp"},
			},
		}},
		Volumes: []corev1.Volume{
			{Name: "script", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: name},
				DefaultMode:          int32Ptr(0o444),
			}}},
			{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		},
	}
	if needsAPI {
		pod.ServiceAccountName = name
		m.ServiceAccount = &corev1.ServiceAccount{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
			ObjectMeta: meta(),
		}
		m.Role = &rbacv1.Role{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"},
			ObjectMeta: meta(),
			Rules:      run.Permissions,
		}
		m.RoleBinding = &rbacv1.RoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
			ObjectMeta: meta(),
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: name},
			Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: name, Namespace: ns}},
		}
	}

	// backoffLimit 0: a failed script is not retried. Retrying a script with
	// side effects is a decision for its author, and it would break the early
	// deletion of the run's Secret.
	m.Job = &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: meta(),
		Spec: batchv1.JobSpec{
			Suspend:                 boolPtr(true),
			BackoffLimit:            int32Ptr(0),
			ActiveDeadlineSeconds:   int64Ptr(int64(run.Deadline.Std().Seconds())),
			TTLSecondsAfterFinished: int32Ptr(int32(run.TTL.Std().Seconds())),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: copyMap(labels), Annotations: copyMap(annotations)},
				Spec:       pod,
			},
		},
	}
	return m
}

func defaultResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		},
	}
}

func copyMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func boolPtr(b bool) *bool    { return &b }
func int64Ptr(i int64) *int64 { return &i }
func int32Ptr(i int32) *int32 { return &i }
