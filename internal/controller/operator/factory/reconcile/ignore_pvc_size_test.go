package reconcile

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/k8stools"
)

func TestStatefulSetIgnorePVCSize(t *testing.T) {
	SetIgnorePVCSize(true)
	t.Cleanup(func() { SetIgnorePVCSize(false) })

	for _, desiredSize := range []string{"5Gi", "15Gi"} {
		t.Run(desiredSize, func(t *testing.T) {
			existingSTS := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: "ignore-pvc-size", Namespace: "default"},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To[int32](1),
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ignore-pvc-size"}},
					UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
						Type: appsv1.RollingUpdateStatefulSetStrategyType,
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ignore-pvc-size"}},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "app", Image: "old-image"}},
						},
					},
					VolumeClaimTemplates: []corev1.PersistentVolumeClaim{*newIgnoreSizePVC("data", "10Gi")},
				},
				Status: appsv1.StatefulSetStatus{Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1},
			}
			existingSTS.Spec.VolumeClaimTemplates[0].Annotations = map[string]string{"managed": "true"}
			desiredSTS := existingSTS.DeepCopy()
			desiredSTS.Spec.Template.Spec.Containers[0].Image = "new-image"
			desiredSTS.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse(desiredSize)

			livePVC := newIgnoreSizePVC("data-ignore-pvc-size-0", "20Gi")
			livePVC.Namespace = "default"
			livePVC.Labels = map[string]string{"app": "ignore-pvc-size"}
			livePVC.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}
			livePVC.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
				Type:   corev1.PersistentVolumeClaimResizing,
				Status: corev1.ConditionTrue,
			}}

			cl := k8stools.GetTestClientWithActionsAndObjects([]runtime.Object{existingSTS, livePVC})
			synctest.Test(t, func(t *testing.T) {
				require.NoError(t, StatefulSet(context.Background(), cl, desiredSTS, existingSTS.DeepCopy(), nil, nil))
			})

			nsn := types.NamespacedName{Name: existingSTS.Name, Namespace: existingSTS.Namespace}
			var gotSTS appsv1.StatefulSet
			require.NoError(t, cl.Get(context.Background(), nsn, &gotSTS))
			assert.Equal(t, "new-image", gotSTS.Spec.Template.Spec.Containers[0].Image)
			assert.Equal(t, "10Gi", gotSTS.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String())

			pvcNSN := types.NamespacedName{Name: livePVC.Name, Namespace: livePVC.Namespace}
			var gotPVC corev1.PersistentVolumeClaim
			require.NoError(t, cl.Get(context.Background(), pvcNSN, &gotPVC))
			assert.Equal(t, "20Gi", gotPVC.Spec.Resources.Requests.Storage().String())
			assert.Equal(t, "true", gotPVC.Annotations["managed"])
			assert.NotContains(t, cl.Actions, k8stools.ClientAction{Verb: "Delete", Kind: "StatefulSet", Resource: nsn})
			assert.Contains(t, cl.Actions, k8stools.ClientAction{Verb: "Update", Kind: "PersistentVolumeClaim", Resource: pvcNSN})
		})
	}
}

func TestPersistentVolumeClaimIgnorePVCSize(t *testing.T) {
	SetIgnorePVCSize(true)
	t.Cleanup(func() { SetIgnorePVCSize(false) })

	for _, desiredSize := range []string{"5Gi", "15Gi"} {
		t.Run(desiredSize, func(t *testing.T) {
			existingPVC := newIgnoreSizePVC("standalone", "20Gi")
			existingPVC.Namespace = "default"
			existingPVC.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}
			existingPVC.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
				Type:   corev1.PersistentVolumeClaimResizing,
				Status: corev1.ConditionTrue,
			}}
			desiredPVC := existingPVC.DeepCopy()
			desiredPVC.Annotations = map[string]string{"managed": "true"}
			desiredPVC.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse(desiredSize)

			cl := k8stools.GetTestClientWithActionsAndObjects([]runtime.Object{existingPVC})
			synctest.Test(t, func(t *testing.T) {
				require.NoError(t, PersistentVolumeClaim(context.Background(), cl, desiredPVC, existingPVC.DeepCopy(), nil))
			})

			nsn := types.NamespacedName{Name: existingPVC.Name, Namespace: existingPVC.Namespace}
			assert.Equal(t, []k8stools.ClientAction{
				{Verb: "Get", Kind: "PersistentVolumeClaim", Resource: nsn},
				{Verb: "Update", Kind: "PersistentVolumeClaim", Resource: nsn},
			}, cl.Actions)
			var gotPVC corev1.PersistentVolumeClaim
			require.NoError(t, cl.Get(context.Background(), nsn, &gotPVC))
			assert.Equal(t, "20Gi", gotPVC.Spec.Resources.Requests.Storage().String())
			assert.Equal(t, "true", gotPVC.Annotations["managed"])
		})
	}
}

func TestPersistentVolumeClaimIgnorePVCSizeCreate(t *testing.T) {
	SetIgnorePVCSize(true)
	t.Cleanup(func() { SetIgnorePVCSize(false) })

	newPVC := newIgnoreSizePVC("new-pvc", "7Gi")
	newPVC.Namespace = "default"
	cl := k8stools.GetTestClientWithActionsAndObjects(nil)
	require.NoError(t, PersistentVolumeClaim(context.Background(), cl, newPVC, nil, nil))

	nsn := types.NamespacedName{Name: newPVC.Name, Namespace: newPVC.Namespace}
	assert.Equal(t, []k8stools.ClientAction{
		{Verb: "Get", Kind: "PersistentVolumeClaim", Resource: nsn},
		{Verb: "Create", Kind: "PersistentVolumeClaim", Resource: nsn},
	}, cl.Actions)
	var gotPVC corev1.PersistentVolumeClaim
	require.NoError(t, cl.Get(context.Background(), nsn, &gotPVC))
	assert.Equal(t, "7Gi", gotPVC.Spec.Resources.Requests.Storage().String())
}

func newIgnoreSizePVC(name, size string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			},
		},
	}
}
