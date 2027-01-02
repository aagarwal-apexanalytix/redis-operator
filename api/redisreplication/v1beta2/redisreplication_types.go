package v1beta2

import (
	common "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type RedisReplicationSpec struct {
	Size                          *int32                            `json:"clusterSize"`
	KubernetesConfig              common.KubernetesConfig           `json:"kubernetesConfig"`
	RedisExporter                 *common.RedisExporter             `json:"redisExporter,omitempty"`
	RedisConfig                   *common.RedisConfig               `json:"redisConfig,omitempty"`
	Storage                       *common.Storage                   `json:"storage,omitempty"`
	NodeSelector                  map[string]string                 `json:"nodeSelector,omitempty"`
	PodSecurityContext            *corev1.PodSecurityContext        `json:"podSecurityContext,omitempty"`
	SecurityContext               *corev1.SecurityContext           `json:"securityContext,omitempty"`
	PriorityClassName             string                            `json:"priorityClassName,omitempty"`
	Affinity                      *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations                   *[]corev1.Toleration              `json:"tolerations,omitempty"`
	TLS                           *common.TLSConfig                 `json:"TLS,omitempty"`
	PodDisruptionBudget           *common.RedisPodDisruptionBudget  `json:"pdb,omitempty"`
	ACL                           *common.ACLConfig                 `json:"acl,omitempty"`
	ReadinessProbe                *corev1.Probe                     `json:"readinessProbe,omitempty" protobuf:"bytes,11,opt,name=readinessProbe"`
	LivenessProbe                 *corev1.Probe                     `json:"livenessProbe,omitempty" protobuf:"bytes,12,opt,name=livenessProbe"`
	InitContainer                 *common.InitContainer             `json:"initContainer,omitempty"`
	Sidecars                      *[]common.Sidecar                 `json:"sidecars,omitempty"`
	ServiceAccountName            *string                           `json:"serviceAccountName,omitempty"`
	TerminationGracePeriodSeconds *int64                            `json:"terminationGracePeriodSeconds,omitempty" protobuf:"varint,4,opt,name=terminationGracePeriodSeconds"`
	EnvVars                       *[]corev1.EnvVar                  `json:"env,omitempty"`
	TopologySpreadConstrains      []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	HostPort                      *int                              `json:"hostPort,omitempty"`
	Sentinel                      *Sentinel                         `json:"sentinel,omitempty"`
	// PodManagementPolicy controls how pods are created during initial scale up,
	// when replacing pods on nodes, or when scaling down. This field is immutable
	// on an existing StatefulSet; changing it for a running cluster requires
	// recreating the StatefulSet (e.g. via the
	// redis.opstreelabs.in/recreate-statefulset annotation), otherwise the change
	// is ignored.
	// +optional
	// +kubebuilder:validation:Enum=OrderedReady;Parallel
	PodManagementPolicy *string `json:"podManagementPolicy,omitempty"`
	// StartGuard makes a pod without data ask the Sentinels and the other pods before Redis starts, so that it joins
	// as a replica instead of starting as an empty master. It is off when this is not set. It is meant for sets
	// without storage that a RedisSentinel watches, and is ignored for a set with a volume claim or with one pod.
	// +optional
	StartGuard *StartGuard `json:"startGuard,omitempty"`
}

// StartGuard says how a pod reaches the Sentinels of its set.
type StartGuard struct {
	// SentinelService is a service that resolves to the addresses of the Sentinels, a headless one.
	// +kubebuilder:validation:MinLength=1
	SentinelService string `json:"sentinelService"`
	// MasterGroupName is the name that the Sentinels use for this set.
	// +kubebuilder:default:=myMaster
	MasterGroupName string `json:"masterGroupName,omitempty"`
	// SentinelTLS is set when the Sentinels want TLS. The certificate of the set is used.
	SentinelTLS bool `json:"sentinelTLS,omitempty"`
	// SentinelPasswordSecret is the password of the Sentinels, when they have one.
	SentinelPasswordSecret *common.ExistingPasswordSecret `json:"sentinelPasswordSecret,omitempty"`
	// SafeRollout lets the operator renew the pods after a change of their template: copies first, the master last, and
	// each pod only when the one before is whole for the Sentinels too. It is off when this is not set.
	SafeRollout bool `json:"safeRollout,omitempty"`
	// DownAfterMilliseconds and FailoverTimeout are the settings of the Sentinels. A pod waits for a normal failover
	// before it acts itself, and that takes longer with higher values.
	// +kubebuilder:default:="5000"
	DownAfterMilliseconds string `json:"downAfterMilliseconds,omitempty"`
	// +kubebuilder:default:="10000"
	FailoverTimeout string `json:"failoverTimeout,omitempty"`
}

type Sentinel struct {
	common.KubernetesConfig       `json:",inline"`
	common.SentinelConfig         `json:",inline"`
	Size                          int32                             `json:"size"`
	Affinity                      *corev1.Affinity                  `json:"affinity,omitempty"`
	Tolerations                   *[]corev1.Toleration              `json:"tolerations,omitempty"`
	NodeSelector                  map[string]string                 `json:"nodeSelector,omitempty"`
	TopologySpreadConstraints     []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	PodSecurityContext            *corev1.PodSecurityContext        `json:"podSecurityContext,omitempty"`
	SecurityContext               *corev1.SecurityContext           `json:"securityContext,omitempty"`
	PriorityClassName             string                            `json:"priorityClassName,omitempty"`
	TerminationGracePeriodSeconds *int64                            `json:"terminationGracePeriodSeconds,omitempty"`
	ServiceAccountName            *string                           `json:"serviceAccountName,omitempty"`
	// PodDisruptionBudget configures a PodDisruptionBudget for the Sentinel pods.
	// The top-level spec.pdb covers only the Redis pods.
	// +optional
	PodDisruptionBudget *common.RedisPodDisruptionBudget `json:"pdb,omitempty"`
}

func (cr *RedisReplicationSpec) GetReplicationCounts(t string) int32 {
	replica := cr.Size
	return *replica
}

func (cr *RedisReplicationSpec) GetRedisDynamicConfig() []string {
	if cr.RedisConfig != nil && len(cr.RedisConfig.DynamicConfig) > 0 {
		return cr.RedisConfig.DynamicConfig
	}
	return []string{}
}

// ConnectionInfo provides connection details for clients to connect to Redis
type ConnectionInfo struct {
	// Host is the service FQDN
	Host string `json:"host,omitempty"`
	// Port is the service port
	Port int `json:"port,omitempty"`
	// MasterName is the Sentinel master group name, only set when Sentinel mode is enabled
	// +optional
	MasterName string `json:"masterName,omitempty"`
}

// RedisStatus defines the observed state of Redis
type RedisReplicationStatus struct {
	MasterNode string `json:"masterNode,omitempty"`
	// ConnectionInfo provides connection details for clients to connect to Redis
	// +optional
	ConnectionInfo *ConnectionInfo `json:"connectionInfo,omitempty"`
	// StartGuard is what the operator must still know after a restart. It is only written while startGuard is on.
	// +optional
	StartGuard *StartGuardStatus `json:"startGuard,omitempty"`
	// RolloutHeld is set while safeRollout keeps Kubernetes from renewing the pods.
	// +optional
	RolloutHeld bool `json:"rolloutHeld,omitempty"`
}

// StartGuardStatus is the last look of the operator at a set with the start guard.
type StartGuardStatus struct {
	// SilentPods could hold data when the set had no master. It is empty while the set has one.
	// +optional
	SilentPods []string `json:"silentPods,omitempty"`
	// MasterIDs are the replication and process ids of the last master. It is empty when that had no data.
	// +optional
	MasterIDs []string `json:"masterIDs,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Master",type="string",JSONPath=".status.masterNode"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// Redis is the Schema for the redis API
type RedisReplication struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RedisReplicationSpec   `json:"spec"`
	Status RedisReplicationStatus `json:"status,omitempty"`
}

func (rr *RedisReplication) GetStatefulSetName() string {
	return rr.Name
}

// +kubebuilder:object:root=true

// RedisList contains a list of Redis
type RedisReplicationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RedisReplication `json:"items"`
}

//nolint:gochecknoinits
func init() {
	SchemeBuilder.Register(&RedisReplication{}, &RedisReplicationList{})
}
