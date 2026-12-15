package vmalert

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"

	"gopkg.in/yaml.v2"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	vmv1beta1 "github.com/VictoriaMetrics/operator/api/operator/v1beta1"
	"github.com/VictoriaMetrics/operator/internal/config"
	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/build"
	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/k8stools"
	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/logger"
	"github.com/VictoriaMetrics/operator/internal/controller/operator/factory/reconcile"
)

// CreateOrUpdateRuleConfigMaps conditionally selects vmrules and stores content at configmaps.
// Alerting rules are dropped when hasNotifiers is false, since vmalert would have nowhere to
// send them; recording rules are unaffected.
func CreateOrUpdateRuleConfigMaps(ctx context.Context, rclient client.Client, cr *vmv1beta1.VMAlert, childCR *vmv1beta1.VMRule, hasNotifiers bool) ([]string, error) {
	// fast path
	if cr.IsUnmanaged() {
		return nil, nil
	}
	return reconcileVMAlertConfig(ctx, rclient, cr, childCR, hasNotifiers)
}

func reconcileConfigsData(ctx context.Context, rclient client.Client, cr *vmv1beta1.VMAlert, files []ruleFile) ([]string, error) {
	previousBucketCount, err := currentRuleBucketCount(ctx, rclient, cr)
	if err != nil {
		return nil, err
	}
	newConfigMaps, manifestCM, err := makeRulesConfigMaps(cr, files, previousBucketCount)
	if err != nil {
		return nil, fmt.Errorf("cannot build rule configmaps for vmalert: %w", err)
	}
	newConfigMapNames := make([]string, 0, len(newConfigMaps)+1)
	owner := cr.AsOwner()
	for i := range newConfigMaps {
		cm := &newConfigMaps[i]
		if _, err := reconcile.ConfigMap(ctx, rclient, cm, nil, &owner); err != nil {
			return nil, err
		}
		newConfigMapNames = append(newConfigMapNames, cm.Name)
	}
	if _, err := reconcile.ConfigMap(ctx, rclient, manifestCM, nil, &owner); err != nil {
		return nil, err
	}
	return append(newConfigMapNames, manifestCM.Name), nil
}

func reconcileVMAlertConfig(ctx context.Context, rclient client.Client, cr *vmv1beta1.VMAlert, childCR *vmv1beta1.VMRule, hasNotifiers bool) ([]string, error) {
	pos, files, err := selectRules(ctx, rclient, cr, hasNotifiers)
	if err != nil {
		return nil, err
	}
	cmNames, err := reconcileConfigsData(ctx, rclient, cr, files)
	if err != nil {
		return nil, err
	}
	parentObject := fmt.Sprintf("%s.%s.vmalert", cr.Name, cr.Namespace)
	if childCR != nil {
		if o := pos.rules.Get(childCR); o != nil {
			// fast path update a single object that triggered event
			// it should be fast path for the most cases
			if err := reconcile.StatusForChildObject(ctx, rclient, parentObject, o); err != nil {
				return nil, err
			}
			return cmNames, nil
		}
	}
	if err := reconcile.StatusForChildObjects(ctx, rclient, parentObject, pos.rules.All()); err != nil {
		return nil, err
	}
	return cmNames, nil
}

type parsedObjects struct {
	rules *build.ChildObjects[*vmv1beta1.VMRule]
}

type ruleFile struct {
	key    string
	groups []vmv1beta1.RuleGroup
}

// selectRules selects one stable file per VMRule. When hasNotifiers is false, alerting rules are
// dropped from each group (vmalert has nowhere to send them); groups left with no rules are
// skipped entirely. Recording rules are always kept.
func selectRules(ctx context.Context, rclient client.Client, cr *vmv1beta1.VMAlert, hasNotifiers bool) (*parsedObjects, []ruleFile, error) {
	var rules []*vmv1beta1.VMRule
	var nsn []string
	if !build.IsControllerDisabled("VMRule") {
		opts := &k8stools.SelectorOpts{
			SelectAll:         cr.Spec.SelectAllByDefault,
			ObjectSelector:    cr.Spec.RuleSelector,
			NamespaceSelector: cr.Spec.RuleNamespaceSelector,
			DefaultNamespace:  cr.Namespace,
		}
		if err := k8stools.VisitSelected(ctx, rclient, opts, func(list *vmv1beta1.VMRuleList) {
			for _, item := range list.Items {
				if !item.DeletionTimestamp.IsZero() {
					continue
				}
				rules = append(rules, item.DeepCopy())
				nsn = append(nsn, fmt.Sprintf("%s/%s", item.Namespace, item.Name))
			}
		}); err != nil {
			return nil, nil, err
		}
		if cr.NeedDedupRules() {
			logger.WithContext(ctx).Info("deduplicating vmalert rules")
			rules = deduplicateRules(ctx, rules)
		}
	}
	pos := &parsedObjects{rules: build.NewChildObjects("vmrule", rules, nsn)}
	var files []ruleFile
	pos.rules.ForEachCollectSkipInvalid(func(rule *vmv1beta1.VMRule) error {
		if !build.MustSkipRuntimeValidation() {
			if err := rule.Validate(); err != nil {
				return err
			}
		}
		var groups []vmv1beta1.RuleGroup
		for _, group := range rule.Spec.Groups {
			if cr.Spec.EnforcedNamespaceLabel != "" {
				for j := range group.Rules {
					if group.Rules[j].Labels == nil {
						group.Rules[j].Labels = map[string]string{}
					}
					group.Rules[j].Labels[cr.Spec.EnforcedNamespaceLabel] = rule.Namespace
				}
			}
			if !hasNotifiers {
				before := len(group.Rules)
				group.Rules = dropAlertingRules(group.Rules)
				if len(group.Rules) != before {
					logger.WithContext(ctx).Info("ignoring alerting rules: vmalert has no notifiers configured",
						"vmrule", rule.Name, "group", group.Name)
				}
				if len(group.Rules) == 0 {
					continue
				}
			}
			groups = append(groups, group)
		}
		if len(groups) > 0 {
			files = append(files, ruleFile{key: ruleFileKey(rule.Namespace, rule.Name), groups: groups})
		}
		return nil
	})
	pos.rules.UpdateMetrics(ctx)
	sort.Slice(files, func(i, j int) bool { return files[i].key < files[j].key })
	return pos, files, nil
}

func ruleFileKey(namespace, name string) string {
	return namespace + "." + name + ".yaml"
}

// dropAlertingRules returns rules with alerting rules removed, keeping recording rules.
func dropAlertingRules(rules []vmv1beta1.Rule) []vmv1beta1.Rule {
	filtered := make([]vmv1beta1.Rule, 0, len(rules))
	for _, r := range rules {
		if r.Alert != "" {
			continue
		}
		filtered = append(filtered, r)
	}
	return filtered
}

const rulesManifestFilename = "rules-manifest.json"

type rulesManifest struct {
	Generation  string              `json:"generation"`
	BucketCount int                 `json:"bucketCount"`
	Files       []rulesManifestFile `json:"files"`
}

type rulesManifestFile struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

type compressedRuleFile struct {
	key        string
	compressed []byte
}

func compressRuleFiles(files []ruleFile, limit int) ([]compressedRuleFile, error) {
	result := make([]compressedRuleFile, 0, len(files))
	for _, f := range files {
		data, err := yaml.Marshal(vmv1beta1.VMRuleSpec{Groups: f.groups})
		if err != nil {
			return nil, fmt.Errorf("cannot marshal rule groups for %s: %w", f.key, err)
		}
		compressed, err := build.GzipConfig(data)
		if err != nil {
			return nil, fmt.Errorf("cannot compress rule groups for %s: %w", f.key, err)
		}
		if len(compressed) > limit {
			return nil, fmt.Errorf("VMRule file=%s compressed size=%d exceeds budget=%d", f.key, len(compressed), limit)
		}
		result = append(result, compressedRuleFile{key: f.key, compressed: compressed})
	}
	return result, nil
}

func packCompressedFiles(files []compressedRuleFile, limit int) [][]compressedRuleFile {
	var result [][]compressedRuleFile
	var current []compressedRuleFile
	var currentSize int
	for _, f := range files {
		if len(current) > 0 && currentSize+len(f.compressed) > limit {
			result = append(result, current)
			current = nil
			currentSize = 0
		}
		current = append(current, f)
		currentSize += len(f.compressed)
	}
	if len(current) > 0 {
		result = append(result, current)
	}
	return result
}

func makeRulesConfigMaps(cr *vmv1beta1.VMAlert, files []ruleFile, previousBucketCount int) ([]corev1.ConfigMap, *corev1.ConfigMap, error) {
	limit := config.MustGetBaseConfig().ConfigDataBudgetBytes
	if len(files) == 0 {
		files = []ruleFile{{key: "empty.yaml", groups: []vmv1beta1.RuleGroup{}}}
	}
	compressed, err := compressRuleFiles(files, limit)
	if err != nil {
		return nil, nil, err
	}
	buckets := packCompressedFiles(compressed, limit)
	bucketCount := max(len(buckets), previousBucketCount, 1)
	manifest := rulesManifest{BucketCount: bucketCount, Files: make([]rulesManifestFile, 0, len(compressed))}
	for _, f := range compressed {
		manifest.Files = append(manifest.Files, rulesManifestFile{
			Name:   f.key,
			SHA256: fmt.Sprintf("%x", sha256.Sum256(f.compressed)),
		})
	}
	generationInput := struct {
		BucketCount int                 `json:"bucketCount"`
		Files       []rulesManifestFile `json:"files"`
	}{BucketCount: manifest.BucketCount, Files: manifest.Files}
	generationData, err := json.Marshal(generationInput)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot marshal rule generation input: %w", err)
	}
	manifest.Generation = fmt.Sprintf("%x", sha256.Sum256(generationData))
	manifestData, err := json.Marshal(manifest)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot marshal rule generation manifest: %w", err)
	}

	cms := make([]corev1.ConfigMap, 0, bucketCount)
	for i := 0; i < bucketCount; i++ {
		binData := make(map[string][]byte)
		if i < len(buckets) {
			for _, f := range buckets[i] {
				binData[f.key] = f.compressed
			}
		}
		cms = append(cms, corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:            ruleConfigMapName(cr.Name) + "-" + strconv.Itoa(i),
				Namespace:       cr.Namespace,
				Labels:          cr.FinalLabels(),
				OwnerReferences: []metav1.OwnerReference{cr.AsOwner()},
			},
			BinaryData: binData,
		})
	}
	manifestCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            ruleManifestConfigMapName(cr.Name),
			Namespace:       cr.Namespace,
			Labels:          cr.FinalLabels(),
			OwnerReferences: []metav1.OwnerReference{cr.AsOwner()},
		},
		Data: map[string]string{rulesManifestFilename: string(manifestData)},
	}
	return cms, manifestCM, nil
}

func currentRuleBucketCount(ctx context.Context, rclient client.Client, cr *vmv1beta1.VMAlert) (int, error) {
	nsn := types.NamespacedName{Name: ruleManifestConfigMapName(cr.Name), Namespace: cr.Namespace}
	var cm corev1.ConfigMap
	if err := rclient.Get(ctx, nsn, &cm); err != nil {
		if k8serrors.IsNotFound(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("cannot get previous rule generation manifest=%s: %w", nsn.String(), err)
	}
	data, ok := cm.Data[rulesManifestFilename]
	if !ok {
		return 0, fmt.Errorf("previous rule generation manifest=%s has no %s key", nsn.String(), rulesManifestFilename)
	}
	var manifest rulesManifest
	if err := json.Unmarshal([]byte(data), &manifest); err != nil {
		return 0, fmt.Errorf("cannot parse previous rule generation manifest=%s: %w", nsn.String(), err)
	}
	if manifest.BucketCount < 1 {
		return 0, fmt.Errorf("previous rule generation manifest=%s has invalid bucketCount=%d", nsn.String(), manifest.BucketCount)
	}
	return manifest.BucketCount, nil
}

func ruleManifestConfigMapName(vmName string) string {
	return ruleConfigMapName(vmName) + "-manifest"
}

func ruleConfigMapName(vmName string) string {
	return "vm-" + vmName + "-rulefiles"
}

// deduplicateRules - takes list of vmRules and modifies it
// by removing duplicates.
// possible duplicates:
// group name across single vmRule. group might include non-duplicate rules.
// rules in group, must include uniq combination of values.
func deduplicateRules(ctx context.Context, origin []*vmv1beta1.VMRule) []*vmv1beta1.VMRule {
	// deduplicate rules across groups.
	for _, vmRule := range origin {
		for i, grp := range vmRule.Spec.Groups {
			uniqRules := sets.New[uint64]()
			rules := make([]vmv1beta1.Rule, 0, len(grp.Rules))
			for _, rule := range grp.Rules {
				ruleID := calculateRuleID(rule)
				if uniqRules.Has(ruleID) {
					logger.WithContext(ctx).Info(fmt.Sprintf("duplicate rule=%q found at group=%q for vmrule=%q", rule.Expr, grp.Name, vmRule.Name))
				} else {
					uniqRules.Insert(ruleID)
					rules = append(rules, rule)
				}
			}
			grp.Rules = rules
			vmRule.Spec.Groups[i] = grp
		}
	}
	return origin
}

func calculateRuleID(r vmv1beta1.Rule) uint64 {
	h := fnv.New64a()
	h.Write([]byte(r.Expr)) //nolint:errcheck
	if r.Record != "" {
		h.Write([]byte("recording")) //nolint:errcheck
		h.Write([]byte(r.Record))    //nolint:errcheck
	} else {
		h.Write([]byte("alerting")) //nolint:errcheck
		h.Write([]byte(r.Alert))    //nolint:errcheck
	}
	kv := sortMap(r.Labels)
	for _, i := range kv {
		h.Write([]byte(i.key))   //nolint:errcheck
		h.Write([]byte(i.value)) //nolint:errcheck
		h.Write([]byte("\xff"))  //nolint:errcheck
	}
	return h.Sum64()
}

type item struct {
	key, value string
}

func sortMap(m map[string]string) []item {
	var kv []item
	for k, v := range m {
		kv = append(kv, item{key: k, value: v})
	}
	sort.Slice(kv, func(i, j int) bool {
		return kv[i].key < kv[j].key
	})
	return kv
}
