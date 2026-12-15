package vmalert

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"sort"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"gopkg.in/yaml.v2"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	vmv1beta1 "github.com/VictoriaMetrics/operator/api/operator/v1beta1"
	"github.com/VictoriaMetrics/operator/internal/config"
	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/build"
	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/k8stools"
)

// groupNamesFromCM decompresses every rule file and returns group names in filename order.
func groupNamesFromCM(t *testing.T, cm corev1.ConfigMap) []string {
	t.Helper()
	keys := make([]string, 0, len(cm.BinaryData))
	for key := range cm.BinaryData {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var names []string
	for _, key := range keys {
		data := cm.BinaryData[key]
		r, err := gzip.NewReader(bytes.NewReader(data))
		if !assert.NoError(t, err) {
			return nil
		}
		decompressed, err := io.ReadAll(r)
		if !assert.NoError(t, err) {
			return nil
		}
		var spec vmv1beta1.VMRuleSpec
		if !assert.NoError(t, yaml.Unmarshal(decompressed, &spec)) {
			return nil
		}
		for _, g := range spec.Groups {
			names = append(names, g.Name)
		}
	}
	return names
}

func TestSelectRules(t *testing.T) {
	type opts struct {
		cr                *vmv1beta1.VMAlert
		hasNotifiers      bool
		predefinedObjects []runtime.Object
		want              []vmv1beta1.RuleGroup
	}

	f := func(o opts) {
		t.Helper()
		ctx := context.Background()
		fclient := k8stools.GetTestClientWithObjects(o.predefinedObjects)
		_, files, err := selectRules(ctx, fclient, o.cr, o.hasNotifiers)
		assert.NoError(t, err)
		var got []vmv1beta1.RuleGroup
		for _, f := range files {
			got = append(got, f.groups...)
		}
		assert.Equal(t, o.want, got)
	}

	// no rules selected when SelectAllByDefault=false and no selectors set
	f(opts{
		cr:   &vmv1beta1.VMAlert{},
		want: nil,
	})

	// namespace selector matching all namespaces picks up the VMRule
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vm-alert", Namespace: "monitor"},
			Spec: vmv1beta1.VMAlertSpec{
				RuleNamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{}},
				RuleSelector:          &metav1.LabelSelector{},
			},
		},
		hasNotifiers: true,
		predefinedObjects: []runtime.Object{
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "error-alert", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{
					Groups: []vmv1beta1.RuleGroup{{
						Name:          "error-alert",
						Interval:      "10s",
						Concurrency:   1,
						EvalOffset:    "10s",
						EvalAlignment: ptr.To(false),
						Rules: []vmv1beta1.Rule{
							{Alert: "alerting", Expr: "up", For: "10s"},
						},
					}},
				},
			},
		},
		want: []vmv1beta1.RuleGroup{{
			Name:          "error-alert",
			Interval:      "10s",
			Concurrency:   1,
			EvalOffset:    "10s",
			EvalAlignment: ptr.To(false),
			Rules: []vmv1beta1.Rule{
				{Alert: "alerting", Expr: "up", For: "10s"},
			},
		}},
	})

	// namespace label filter only includes matching namespaces;
	// the VMRule in "default" (no matching label) is excluded
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vm-alert", Namespace: "monitor"},
			Spec: vmv1beta1.VMAlertSpec{
				RuleNamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"monitoring": "enabled"}},
				RuleSelector:          &metav1.LabelSelector{},
			},
		},
		hasNotifiers: true,
		predefinedObjects: []runtime.Object{
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "monitoring", Labels: map[string]string{"monitoring": "enabled"}}},
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "error-alert", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name: "error-alert", Interval: "10s",
					Rules: []vmv1beta1.Rule{{Record: "recording", Expr: "10", For: "10s"}},
				}}},
			},
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "error-alert-at-monitoring", Namespace: "monitoring"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name: "error-alert", Interval: "10s",
					Rules: []vmv1beta1.Rule{{Alert: "alerting-2", Expr: "10", For: "10s"}},
				}}},
			},
		},
		want: []vmv1beta1.RuleGroup{{
			Name: "error-alert", Interval: "10s",
			Rules: []vmv1beta1.Rule{{Alert: "alerting-2", Expr: "10", For: "10s"}},
		}},
	})

	// SelectAllByDefault with duplicate group name across VMRules: both are returned; packing
	// will place them in separate ConfigMaps since group names must be unique within a file.
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vm-alert", Namespace: "monitor"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		hasNotifiers: true,
		predefinedObjects: []runtime.Object{
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "monitoring", Labels: map[string]string{"monitoring": "enabled"}}},
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "error-alert", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name: "error-alert", Interval: "10s",
					Rules: []vmv1beta1.Rule{{Alert: "err indicator", Expr: "rate(err_metric[1m]) > 10", For: "10s"}},
				}}},
			},
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "error-alert-at-monitoring", Namespace: "monitoring"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name: "error-alert", Interval: "10s",
					Rules: []vmv1beta1.Rule{{Alert: "alerting-2", Expr: "up", For: "10s"}},
				}}},
			},
		},
		// both groups are returned; "default" sorts first so its group appears at index 0
		want: []vmv1beta1.RuleGroup{
			{Name: "error-alert", Interval: "10s",
				Rules: []vmv1beta1.Rule{{Alert: "err indicator", Expr: "rate(err_metric[1m]) > 10", For: "10s"}}},
			{Name: "error-alert", Interval: "10s",
				Rules: []vmv1beta1.Rule{{Alert: "alerting-2", Expr: "up", For: "10s"}}},
		},
	})

	// SelectAllByDefault=false with no selectors: nothing is selected
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vm-alert", Namespace: "monitoring"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: false},
		},
		predefinedObjects: []runtime.Object{
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "error-alert", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name: "error-alert", Interval: "10s",
					Rules: []vmv1beta1.Rule{{Expr: "10", For: "10s"}},
				}}},
			},
		},
		want: nil,
	})

	// hasNotifiers=false: alerting rules are dropped, recording rules in the same group are kept
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vm-alert", Namespace: "monitor"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		hasNotifiers: false,
		predefinedObjects: []runtime.Object{
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "mixed", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name: "mixed", Interval: "10s",
					Rules: []vmv1beta1.Rule{
						{Record: "job:total", Expr: "vector(1)"},
						{Alert: "JobDown", Expr: "up == 0"},
					},
				}}},
			},
		},
		want: []vmv1beta1.RuleGroup{{
			Name: "mixed", Interval: "10s",
			Rules: []vmv1beta1.Rule{{Record: "job:total", Expr: "vector(1)"}},
		}},
	})

	// hasNotifiers=false: a group with only alerting rules is dropped entirely
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vm-alert", Namespace: "monitor"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		hasNotifiers: false,
		predefinedObjects: []runtime.Object{
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "alerting-only", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
					Name:  "alerting-only",
					Rules: []vmv1beta1.Rule{{Alert: "JobDown", Expr: "up == 0"}},
				}}},
			},
		},
		want: nil,
	})
}

func TestCreateOrUpdateRuleConfigMaps(t *testing.T) {
	type opts struct {
		cr                *vmv1beta1.VMAlert
		hasNotifiers      bool
		want              []string
		predefinedObjects []runtime.Object
	}

	f := func(o opts) {
		t.Helper()
		fclient := k8stools.GetTestClientWithObjects(o.predefinedObjects)
		got, err := CreateOrUpdateRuleConfigMaps(context.TODO(), fclient, o.cr, nil, o.hasNotifiers)
		assert.NoError(t, err)
		if o.want == nil {
			assert.Nil(t, got)
		} else {
			assert.Equal(t, append(o.want, ruleManifestConfigMapName(o.cr.Name)), got)
		}
	}

	// IsUnmanaged when no selectors and SelectAllByDefault=false: returns nil without creating ConfigMaps
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "base-vmalert"},
		},
	})

	// SelectAllByDefault with no rules: still creates an empty placeholder ConfigMap
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "base-vmalert"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		want: []string{"vm-base-vmalert-rulefiles-0"},
	})

	// only recording rules selected: reconciles fine regardless of notifiers
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "base-vmalert"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		want: []string{"vm-base-vmalert-rulefiles-0"},
		predefinedObjects: []runtime.Object{
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "recording-only", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{
					Groups: []vmv1beta1.RuleGroup{{
						Name:  "recording-only",
						Rules: []vmv1beta1.Rule{{Record: "job:total", Expr: "vector(1)"}},
					}},
				},
			},
		},
	})

	// alerting rule selected with notifiers configured: kept as-is
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "base-vmalert"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		hasNotifiers: true,
		want:         []string{"vm-base-vmalert-rulefiles-0"},
		predefinedObjects: []runtime.Object{
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "with-alert", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{
					Groups: []vmv1beta1.RuleGroup{{
						Name: "with-alert",
						Rules: []vmv1beta1.Rule{
							{Record: "job:total", Expr: "vector(1)"},
							{Alert: "JobDown", Expr: "up == 0"},
						},
					}},
				},
			},
		},
	})

	// alerting-only rule selected with no notifiers: group is dropped entirely, empty placeholder
	// ConfigMap is created instead
	f(opts{
		cr: &vmv1beta1.VMAlert{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "base-vmalert"},
			Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
		},
		hasNotifiers: false,
		want:         []string{"vm-base-vmalert-rulefiles-0"},
		predefinedObjects: []runtime.Object{
			&vmv1beta1.VMRule{
				ObjectMeta: metav1.ObjectMeta{Name: "with-alert", Namespace: "default"},
				Spec: vmv1beta1.VMRuleSpec{
					Groups: []vmv1beta1.RuleGroup{{
						Name:  "with-alert",
						Rules: []vmv1beta1.Rule{{Alert: "JobDown", Expr: "up == 0"}},
					}},
				},
			},
		},
	})
}

// TestCreateOrUpdateRuleConfigMaps_EmptyPlaceholder checks the placeholder ConfigMap created for
// zero selected groups has no groups in it, so vmalert's -rule glob has a valid target instead of
// erroring, and going from 0 to 1 group only changes this ConfigMap's content rather than adding a
// new mount to the pod spec.
func TestCreateOrUpdateRuleConfigMaps_EmptyPlaceholder(t *testing.T) {
	ctx := context.TODO()
	cr := &vmv1beta1.VMAlert{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "base-vmalert"},
		Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
	}
	fclient := k8stools.GetTestClientWithObjects(nil)
	names, err := CreateOrUpdateRuleConfigMaps(ctx, fclient, cr, nil, true)
	assert.NoError(t, err)
	if !assert.Equal(t, []string{"vm-base-vmalert-rulefiles-0", "vm-base-vmalert-rulefiles-manifest"}, names) {
		return
	}

	var cm corev1.ConfigMap
	assert.NoError(t, fclient.Get(ctx, types.NamespacedName{Name: names[0], Namespace: cr.Namespace}, &cm))
	assert.Contains(t, cm.BinaryData, "empty.yaml")
	assert.Empty(t, groupNamesFromCM(t, cm))
}

func TestRuleRebalance(t *testing.T) {
	ctx := context.Background()

	mkRule := func(ns, name, recordName string) *vmv1beta1.VMRule {
		return &vmv1beta1.VMRule{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: vmv1beta1.VMRuleSpec{
				Groups: []vmv1beta1.RuleGroup{{
					Name:  name,
					Rules: []vmv1beta1.Rule{{Record: recordName, Expr: "vector(1)"}},
				}},
			},
		}
	}

	singleGroupData, err := yaml.Marshal(vmv1beta1.VMRuleSpec{Groups: mkRule("default", "rule-x", "job:x:total").Spec.Groups})
	assert.NoError(t, err)
	singleGroupCompressed, err := build.GzipConfig(singleGroupData)
	assert.NoError(t, err)

	origLimit := config.MustGetBaseConfig().ConfigDataBudgetBytes
	config.MustGetBaseConfig().ConfigDataBudgetBytes = len(singleGroupCompressed)
	defer func() { config.MustGetBaseConfig().ConfigDataBudgetBytes = origLimit }()

	ns := "default"
	cr := &vmv1beta1.VMAlert{
		ObjectMeta: metav1.ObjectMeta{Name: "recording", Namespace: ns},
		Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
	}

	ruleB := mkRule(ns, "rule-b", "job:b:total")
	firstRuleCM := "vm-recording-rulefiles-0"
	secondRuleCM := "vm-recording-rulefiles-1"
	manifestCM := "vm-recording-rulefiles-manifest"

	fclient := k8stools.GetTestClientWithObjects([]runtime.Object{ruleB})
	names, err := CreateOrUpdateRuleConfigMaps(ctx, fclient, cr, nil, true)
	assert.NoError(t, err)
	assert.Equal(t, []string{firstRuleCM, manifestCM}, names)

	var cm0, cm1 corev1.ConfigMap
	assert.NoError(t, fclient.Get(ctx, types.NamespacedName{Name: firstRuleCM, Namespace: ns}, &cm0))
	assert.Contains(t, cm0.BinaryData, "default.rule-b.yaml")
	assert.Equal(t, []string{"rule-b"}, groupNamesFromCM(t, cm0))

	ruleA := mkRule(ns, "rule-a", "job:a:total")
	assert.NoError(t, fclient.Create(ctx, ruleA))
	names, err = CreateOrUpdateRuleConfigMaps(ctx, fclient, cr, nil, true)
	assert.NoError(t, err)
	assert.Equal(t, []string{firstRuleCM, secondRuleCM, manifestCM}, names)

	assert.NoError(t, fclient.Get(ctx, types.NamespacedName{Name: firstRuleCM, Namespace: ns}, &cm0))
	assert.NoError(t, fclient.Get(ctx, types.NamespacedName{Name: secondRuleCM, Namespace: ns}, &cm1))
	assert.Equal(t, []string{"rule-a"}, groupNamesFromCM(t, cm0))
	assert.Equal(t, []string{"rule-b"}, groupNamesFromCM(t, cm1))

	var generatedManifest rulesManifest
	assert.NoError(t, fclient.Get(ctx, types.NamespacedName{Name: manifestCM, Namespace: ns}, &cm0))
	assert.NoError(t, json.Unmarshal([]byte(cm0.Data[rulesManifestFilename]), &generatedManifest))
	assert.Equal(t, 2, generatedManifest.BucketCount)
	assert.Len(t, generatedManifest.Files, 2)
	assert.NotEmpty(t, generatedManifest.Generation)

	// Shrinking the rule set keeps the projected ConfigMap set stable.
	assert.NoError(t, fclient.Delete(ctx, ruleA))
	names, err = CreateOrUpdateRuleConfigMaps(ctx, fclient, cr, nil, true)
	assert.NoError(t, err)
	assert.Equal(t, []string{firstRuleCM, secondRuleCM, manifestCM}, names)
	assert.NoError(t, fclient.Get(ctx, types.NamespacedName{Name: secondRuleCM, Namespace: ns}, &cm1))
	assert.Empty(t, cm1.BinaryData)

	// Duplicate group names can coexist because their VMRule filenames differ.
	config.MustGetBaseConfig().ConfigDataBudgetBytes = origLimit
	ruleConflict := &vmv1beta1.VMRule{
		ObjectMeta: metav1.ObjectMeta{Name: "rule-conflict", Namespace: ns},
		Spec: vmv1beta1.VMRuleSpec{
			Groups: []vmv1beta1.RuleGroup{{
				Name:  "rule-a",
				Rules: []vmv1beta1.Rule{{Record: "job:conflict:total", Expr: "vector(1)"}},
			}},
		},
	}
	fclient2 := k8stools.GetTestClientWithObjects([]runtime.Object{ruleA, ruleConflict})
	names, err = CreateOrUpdateRuleConfigMaps(ctx, fclient2, cr, nil, true)
	assert.NoError(t, err)
	assert.Equal(t, []string{firstRuleCM, manifestCM}, names)

	var conflictCM corev1.ConfigMap
	assert.NoError(t, fclient2.Get(ctx, types.NamespacedName{Name: firstRuleCM, Namespace: ns}, &conflictCM))
	assert.Equal(t, []string{"rule-a", "rule-a"}, groupNamesFromCM(t, conflictCM))
}

func TestMakeRulesConfigMapsDeterministicGeneration(t *testing.T) {
	files := []ruleFile{{
		key: "default.example.yaml",
		groups: []vmv1beta1.RuleGroup{{
			Name: "example", Rules: []vmv1beta1.Rule{{Record: "example:total", Expr: "vector(1)"}},
		}},
	}}
	cr := &vmv1beta1.VMAlert{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"}}
	cms, manifestCM, err := makeRulesConfigMaps(cr, files, 3)
	assert.NoError(t, err)
	assert.Len(t, cms, 3)
	assert.Empty(t, cms[1].BinaryData)
	assert.Empty(t, cms[2].BinaryData)

	var first rulesManifest
	assert.NoError(t, json.Unmarshal([]byte(manifestCM.Data[rulesManifestFilename]), &first))
	assert.Equal(t, 3, first.BucketCount)
	assert.Len(t, first.Files, 1)

	_, secondManifestCM, err := makeRulesConfigMaps(cr, files, 3)
	assert.NoError(t, err)
	var second rulesManifest
	assert.NoError(t, json.Unmarshal([]byte(secondManifestCM.Data[rulesManifestFilename]), &second))
	assert.Equal(t, first.Generation, second.Generation)
}

func TestMakeRulesConfigMapsRejectsOversizedRuleFile(t *testing.T) {
	origLimit := config.MustGetBaseConfig().ConfigDataBudgetBytes
	config.MustGetBaseConfig().ConfigDataBudgetBytes = 16
	defer func() { config.MustGetBaseConfig().ConfigDataBudgetBytes = origLimit }()

	files := []ruleFile{{
		key: "default.oversized.yaml",
		groups: []vmv1beta1.RuleGroup{{
			Name: "oversized", Rules: []vmv1beta1.Rule{{Record: "oversized:total", Expr: "vector(1)"}},
		}},
	}}
	cr := &vmv1beta1.VMAlert{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"}}
	_, _, err := makeRulesConfigMaps(cr, files, 0)
	assert.ErrorContains(t, err, "VMRule file=default.oversized.yaml")
}

func TestSelectRulesStableFileKeys(t *testing.T) {
	rules := []runtime.Object{
		&vmv1beta1.VMRule{
			ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default"},
			Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
				Name: "shared", Rules: []vmv1beta1.Rule{{Record: "a:total", Expr: "vector(1)"}},
			}}},
		},
		&vmv1beta1.VMRule{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "monitoring"},
			Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{{
				Name: "shared", Rules: []vmv1beta1.Rule{{Record: "b:total", Expr: "vector(1)"}},
			}}},
		},
	}
	cr := &vmv1beta1.VMAlert{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
		Spec:       vmv1beta1.VMAlertSpec{SelectAllByDefault: true},
	}
	_, files, err := selectRules(context.Background(), k8stools.GetTestClientWithObjects(rules), cr, true)
	assert.NoError(t, err)
	keys := make([]string, 0, len(files))
	for _, f := range files {
		keys = append(keys, f.key)
	}
	assert.Equal(t, []string{"default.a.yaml", "monitoring.b.yaml"}, keys)
}

func Test_deduplicateRules(t *testing.T) {
	f := func(origin, want []*vmv1beta1.VMRule) {
		t.Helper()
		got := deduplicateRules(context.Background(), origin)
		assert.Equal(t, got, want)
	}

	// dedup group
	f([]*vmv1beta1.VMRule{
		{
			Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{
				{
					Name: "group-1",
					Rules: []vmv1beta1.Rule{
						{
							Alert: "alert1",
						},
					},
				},
				{
					Name: "group-2",
					Rules: []vmv1beta1.Rule{
						{
							Alert: "alert1",
						},
					},
				},
			}},
		},
	}, []*vmv1beta1.VMRule{
		{
			Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{
				{
					Name: "group-1",
					Rules: []vmv1beta1.Rule{
						{
							Alert: "alert1",
						},
					},
				},
				{
					Name: "group-2",
					Rules: []vmv1beta1.Rule{
						{
							Alert: "alert1",
						},
					},
				},
			}},
		},
	})

	// dedup group rule
	f([]*vmv1beta1.VMRule{
		{
			Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{
				{
					Name: "group-1",
					Rules: []vmv1beta1.Rule{
						{
							Alert: "alert1",
						},
					},
				},
				{
					Name: "group-2-with-duplicate",
					Rules: []vmv1beta1.Rule{
						{
							Alert:  "alert2",
							Labels: map[string]string{"label1": "value1"},
						},
						{
							Alert: "alert2",
						},
						{
							Alert:  "alert2",
							Labels: map[string]string{"label1": "value1"},
						},
					},
				},
			}},
		},
	}, []*vmv1beta1.VMRule{
		{
			Spec: vmv1beta1.VMRuleSpec{Groups: []vmv1beta1.RuleGroup{
				{
					Name: "group-1",
					Rules: []vmv1beta1.Rule{
						{
							Alert: "alert1",
						},
					},
				},
				{
					Name: "group-2-with-duplicate",
					Rules: []vmv1beta1.Rule{
						{
							Alert:  "alert2",
							Labels: map[string]string{"label1": "value1"},
						},
						{
							Alert: "alert2",
						},
					},
				},
			}},
		},
	})
}

// TestCreateOrUpdate_RecordingRulesOnlyNoNotifier reproduces
// https://github.com/VictoriaMetrics/operator/issues/2388: a VMAlert selecting only
// recording-rule VMRules (no alerting rules) must reconcile successfully without any
// notifier configured.
func TestCreateOrUpdate_RecordingRulesOnlyNoNotifier(t *testing.T) {
	ctx := context.TODO()
	ns := "default"
	cr := &vmv1beta1.VMAlert{
		ObjectMeta: metav1.ObjectMeta{Name: "vmalert", Namespace: ns},
		Spec: vmv1beta1.VMAlertSpec{
			Datasource:         vmv1beta1.VMAlertDatasourceSpec{URL: "http://vmsingle:8428"},
			SelectAllByDefault: true,
		},
	}
	rule := &vmv1beta1.VMRule{
		ObjectMeta: metav1.ObjectMeta{Name: "recording-only", Namespace: ns},
		Spec: vmv1beta1.VMRuleSpec{
			Groups: []vmv1beta1.RuleGroup{{
				Name:  "recording-only",
				Rules: []vmv1beta1.Rule{{Record: "foo1", Expr: "vector(1)"}},
			}},
		},
	}
	fclient := k8stools.GetTestClientWithObjects([]runtime.Object{rule})
	build.AddDefaults(fclient.Scheme())
	fclient.Scheme().Default(cr)

	hasNotifiers := cr.HasNotifiersConfigured()
	assert.False(t, hasNotifiers, "no notifiers configured on this VMAlert")

	cmNames, err := CreateOrUpdateRuleConfigMaps(ctx, fclient, cr, nil, hasNotifiers)
	assert.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		assert.NoError(t, CreateOrUpdate(ctx, cr, fclient, cmNames))
	})
}

func TestCreateOrUpdateCleansStaleRuleConfigMaps(t *testing.T) {
	ctx := context.TODO()
	cr := &vmv1beta1.VMAlert{
		ObjectMeta: metav1.ObjectMeta{Name: "vmalert", Namespace: "default"},
		Spec: vmv1beta1.VMAlertSpec{
			Datasource:         vmv1beta1.VMAlertDatasourceSpec{URL: "http://vmsingle:8428"},
			SelectAllByDefault: true,
		},
	}
	fclient := k8stools.GetTestClientWithObjects(nil)
	build.AddDefaults(fclient.Scheme())
	fclient.Scheme().Default(cr)
	cmNames, err := CreateOrUpdateRuleConfigMaps(ctx, fclient, cr, nil, true)
	assert.NoError(t, err)

	stale := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name:            "vm-vmalert-rulefiles-99",
		Namespace:       cr.Namespace,
		Labels:          cr.FinalLabels(),
		OwnerReferences: []metav1.OwnerReference{cr.AsOwner()},
	}}
	assert.NoError(t, fclient.Create(ctx, stale))
	synctest.Test(t, func(t *testing.T) {
		assert.NoError(t, CreateOrUpdate(ctx, cr, fclient, cmNames))
	})
	var got corev1.ConfigMap
	err = fclient.Get(ctx, types.NamespacedName{Name: stale.Name, Namespace: stale.Namespace}, &got)
	assert.True(t, k8serrors.IsNotFound(err))
}
