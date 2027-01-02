package redisreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

// One operator can have many sets, so only a lost or returned pod may start an extra pass.
func TestOnlyAChangeOfReadyPodsWakesTheController(t *testing.T) {
	woken := 0
	for range 200 {
		before := &appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{ReadyReplicas: 3, CurrentRevision: "a"}}
		after := before.DeepCopy()
		after.Status.CurrentRevision, after.Labels = "b", map[string]string{"a": "b"}
		require.False(t, readyPodsChanged.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}))
		require.False(t, readyPodsChanged.Create(event.CreateEvent{Object: after}), "the operator starts")
		after.Status.ReadyReplicas = 2
		if readyPodsChanged.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}) {
			woken++
		}
	}
	require.Equal(t, 200, woken)
}

func TestSooner(t *testing.T) {
	late := ctrl.Result{RequeueAfter: 30 * time.Second}
	require.Equal(t, 30*time.Second, sooner(late, 0).RequeueAfter)
	require.Equal(t, 2*time.Second, sooner(late, 2*time.Second).RequeueAfter)
	require.Equal(t, 5*time.Second, sooner(ctrl.Result{RequeueAfter: 5 * time.Second}, 10*time.Second).RequeueAfter)
}
