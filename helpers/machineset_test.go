package helpers

import (
	goctx "context"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynclient "sigs.k8s.io/controller-runtime/pkg/client"

	testConfig "github.com/ComplianceAsCode/ocp4e2e/config"
)

const (
	fakeMachineSetName      = "cluster-worker-a"
	fakeMachineAPINamespace = "openshift-machine-api"
	fakeMachineSetLabel     = "machine.openshift.io/cluster-api-machineset"
	machineSetKind          = "MachineSet"
	newestPolicy            = "Newest"
)

// fakeMachine is one Machine of the fake MachineSet.
type fakeMachine struct {
	name     string
	ready    bool
	deleting bool
	// readyIn is how many more MachineSet reads it takes for a new machine to
	// turn ready, goneIn how many more Machine lists a deleting one survives.
	readyIn int
	goneIn  int
}

// fakeMachineAPI stands in for the API server and the machine-API controllers.
// It serves one worker Node, a MachineSet and its Machines, and reacts to
// spec.replicas the way the MachineSet controller does: a scale-up adds a
// machine that turns ready a few reads later, a scale-down marks one machine
// for deletion and removes it a few lists later. As on a real cluster, a
// machine stops counting toward status the moment it is marked for deletion.
//
// Only Get, List and Update are implemented. Any other call lands on the nil
// embedded Client and panics, so a helper that starts using one is noticed.
type fakeMachineAPI struct {
	dynclient.Client

	replicas     int64
	deletePolicy *string
	machines     []*fakeMachine // oldest first
	created      int

	// What the scenario gets wrong.
	neverReady   bool // machines added by a scale-up never turn ready
	neverGone    bool // machines marked for deletion never go away
	deleteOldest bool // scale-down removes the oldest machine, whatever deletePolicy says
	conflicts    int  // number of Updates to reject with a conflict first
	// rejectUpdate, when set, can turn down an Update that got past the conflicts.
	rejectUpdate func(ms *unstructured.Unstructured) error

	// What the helpers did.
	calls          int
	updateAttempts int
	replicaWrites  []int64  // every change of spec.replicas, in order
	policyAtScale  []string // deletePolicy in effect at each of those changes
}

// newFakeMachineAPI returns a settled MachineSet with three ready machines and
// no deletePolicy.
func newFakeMachineAPI() *fakeMachineAPI {
	f := &fakeMachineAPI{replicas: 3}
	for range f.replicas {
		f.addMachine().ready = true
	}
	return f
}

func (f *fakeMachineAPI) addMachine() *fakeMachine {
	m := &fakeMachine{name: fmt.Sprintf("%s-%d", fakeMachineSetName, f.created), readyIn: 2}
	f.created++
	f.machines = append(f.machines, m)
	return m
}

func (f *fakeMachineAPI) liveMachines() []*fakeMachine {
	var live []*fakeMachine
	for _, m := range f.machines {
		if !m.deleting {
			live = append(live, m)
		}
	}
	return live
}

func (f *fakeMachineAPI) machineNames() []string {
	names := make([]string, 0, len(f.machines))
	for _, m := range f.machines {
		names = append(names, m.name)
	}
	return names
}

// reconcile brings the machines in line with spec.replicas.
func (f *fakeMachineAPI) reconcile() {
	live := f.liveMachines()
	for int64(len(live)) < f.replicas {
		live = append(live, f.addMachine())
	}
	for int64(len(live)) > f.replicas {
		// Anything but Newest is free to pick an original machine. Picking
		// the oldest keeps that deterministic.
		victim := 0
		if !f.deleteOldest && f.policy() == newestPolicy {
			victim = len(live) - 1
		}
		live[victim].deleting = true
		live[victim].goneIn = 2
		live = slices.Delete(live, victim, victim+1)
	}
}

func (f *fakeMachineAPI) machineSetObject() map[string]any {
	spec := map[string]any{"replicas": f.replicas}
	if f.deletePolicy != nil {
		spec["deletePolicy"] = *f.deletePolicy
	}
	var total, ready int64
	for _, m := range f.liveMachines() {
		total++
		if m.ready {
			ready++
		}
	}
	return map[string]any{
		"apiVersion": "machine.openshift.io/v1beta1",
		"kind":       machineSetKind,
		"metadata":   map[string]any{"name": fakeMachineSetName, "namespace": fakeMachineAPINamespace},
		"spec":       spec,
		"status":     map[string]any{"replicas": total, "readyReplicas": ready},
	}
}

func machineObject(m *fakeMachine) map[string]any {
	metadata := map[string]any{
		"name":      m.name,
		"namespace": fakeMachineAPINamespace,
		"labels":    map[string]any{fakeMachineSetLabel: fakeMachineSetName},
	}
	if m.deleting {
		metadata["deletionTimestamp"] = "2026-01-01T00:00:00Z"
	}
	return map[string]any{
		"apiVersion": "machine.openshift.io/v1beta1",
		"kind":       "Machine",
		"metadata":   metadata,
	}
}

func (f *fakeMachineAPI) Get(
	_ goctx.Context, key dynclient.ObjectKey, obj dynclient.Object, _ ...dynclient.GetOption,
) error {
	f.calls++
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || key.Namespace != fakeMachineAPINamespace {
		return fmt.Errorf("fake: unexpected Get of %T %s", obj, key)
	}
	switch u.GetKind() {
	case machineSetKind:
		if key.Name != fakeMachineSetName {
			break
		}
		// Reading the MachineSet is what makes time pass for new machines.
		for _, m := range f.machines {
			if m.ready || f.neverReady {
				continue
			}
			m.readyIn--
			m.ready = m.readyIn <= 0
		}
		u.Object = f.machineSetObject()
		return nil
	case "Machine":
		for _, m := range f.machines {
			if m.name == key.Name {
				u.Object = machineObject(m)
				return nil
			}
		}
	}
	return apierrors.NewNotFound(schema.GroupResource{Group: "machine.openshift.io"}, key.Name)
}

func (f *fakeMachineAPI) List(_ goctx.Context, list dynclient.ObjectList, opts ...dynclient.ListOption) error {
	f.calls++
	switch l := list.(type) {
	case *corev1.NodeList:
		l.Items = []corev1.Node{{ObjectMeta: metav1.ObjectMeta{
			Name:        "worker-0",
			Labels:      map[string]string{"node-role.kubernetes.io/worker": ""},
			Annotations: map[string]string{"machine.openshift.io/machine": fakeMachineAPINamespace + "/" + f.machines[0].name},
		}}}
		return nil
	case *unstructured.UnstructuredList:
		listOpts := (&dynclient.ListOptions{}).ApplyOptions(opts)
		ofMachineSet := labels.Set{fakeMachineSetLabel: fakeMachineSetName}
		if l.GetKind() != "MachineList" || listOpts.Namespace != fakeMachineAPINamespace ||
			listOpts.LabelSelector == nil || !listOpts.LabelSelector.Matches(ofMachineSet) {
			break
		}
		// Listing the machines is what makes time pass for deleting ones.
		f.machines = slices.DeleteFunc(f.machines, func(m *fakeMachine) bool {
			if !m.deleting || f.neverGone {
				return false
			}
			m.goneIn--
			return m.goneIn < 0
		})
		l.Items = nil
		for _, m := range f.machines {
			l.Items = append(l.Items, unstructured.Unstructured{Object: machineObject(m)})
		}
		return nil
	}
	return fmt.Errorf("fake: unexpected List of %T with %v", list, opts)
}

func (f *fakeMachineAPI) Update(_ goctx.Context, obj dynclient.Object, _ ...dynclient.UpdateOption) error {
	f.calls++
	f.updateAttempts++
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u.GetKind() != machineSetKind || u.GetName() != fakeMachineSetName {
		return fmt.Errorf("fake: unexpected Update of %T %s", obj, obj.GetName())
	}
	if f.conflicts > 0 {
		f.conflicts--
		return apierrors.NewConflict(
			schema.GroupResource{Group: "machine.openshift.io", Resource: "machinesets"},
			fakeMachineSetName, errors.New("the object has been modified"),
		)
	}
	if f.rejectUpdate != nil {
		if err := f.rejectUpdate(u); err != nil {
			return err
		}
	}

	replicas, found, err := unstructured.NestedInt64(u.Object, "spec", "replicas")
	if err != nil || !found {
		return fmt.Errorf("fake: update without spec.replicas: %w", err)
	}
	policy, hasPolicy, err := unstructured.NestedString(u.Object, "spec", "deletePolicy")
	if err != nil {
		return fmt.Errorf("fake: update with a malformed spec.deletePolicy: %w", err)
	}
	f.deletePolicy = nil
	if hasPolicy {
		f.deletePolicy = &policy
	}
	if replicas != f.replicas {
		f.replicaWrites = append(f.replicaWrites, replicas)
		f.policyAtScale = append(f.policyAtScale, f.policy())
	}
	f.replicas = replicas
	f.reconcile()
	return nil
}

// policy returns spec.deletePolicy, or "" when it is not set.
func (f *fakeMachineAPI) policy() string {
	if f.deletePolicy == nil {
		return ""
	}
	return *f.deletePolicy
}

// machineSetScaleTestConfig polls fast enough for the waits to run out in a
// fraction of a second when a scenario never converges.
func machineSetScaleTestConfig(t *testing.T) *testConfig.TestConfig {
	t.Helper()
	// The waits log every poll, which is hundreds of lines for a scenario that
	// times out.
	out := log.Writer()
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(out) })
	return &testConfig.TestConfig{Platform: "ocp4", APIPollInterval: time.Millisecond}
}

// assertMachineSetRestored checks that the MachineSet is back at three
// replicas with the given deletePolicy and that the validation changed
// spec.replicas exactly as listed.
func assertMachineSetRestored(t *testing.T, f *fakeMachineAPI, wantPolicy string, wantReplicaWrites ...int64) {
	t.Helper()
	if f.replicas != 3 {
		t.Errorf("spec.replicas = %d after the validation, want 3", f.replicas)
	}
	if got := f.policy(); got != wantPolicy {
		t.Errorf("spec.deletePolicy = %q after the validation, want %q", got, wantPolicy)
	}
	if !slices.Equal(f.replicaWrites, wantReplicaWrites) {
		t.Errorf("spec.replicas was changed to %v, want %v", f.replicaWrites, wantReplicaWrites)
	}
}

// assertErrorContains checks that err mentions every one of the fragments.
func assertErrorContains(t *testing.T, err error, fragments ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want one mentioning %q", fragments)
	}
	for _, fragment := range fragments {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("error does not mention %q:\n%v", fragment, err)
		}
	}
}

func TestMachineSetScaleValidationSkipsHyperShift(t *testing.T) {
	tc := machineSetScaleTestConfig(t)
	tc.Platform = "hypershift"
	// A hosted cluster has no Machine API to talk to, so not even a read is
	// acceptable.
	f := &fakeMachineAPI{}

	if err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite"); err != nil {
		t.Fatalf("validation failed on HyperShift: %v", err)
	}
	if f.calls != 0 {
		t.Errorf("validation made %d API calls on HyperShift, want none", f.calls)
	}
}

func TestMachineSetScaleValidationPasses(t *testing.T) {
	for _, originalPolicy := range []string{"", "Random"} {
		t.Run("deletePolicy="+originalPolicy, func(t *testing.T) {
			tc := machineSetScaleTestConfig(t)
			f := newFakeMachineAPI()
			if originalPolicy != "" {
				f.deletePolicy = &originalPolicy
			}
			initial := f.machineNames()

			if err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite"); err != nil {
				t.Fatalf("validation failed: %v", err)
			}

			assertMachineSetRestored(t, f, originalPolicy, 4, 3)
			if !slices.Equal(f.policyAtScale, []string{newestPolicy, newestPolicy}) {
				t.Errorf("deletePolicy while scaling was %q, want Newest both times", f.policyAtScale)
			}
			// The added machine must be gone, not merely marked for deletion,
			// by the time the validation reports success.
			if got := f.machineNames(); !slices.Equal(got, initial) {
				t.Errorf("machines after the validation are %v, want the original %v", got, initial)
			}
		})
	}
}

func TestMachineSetScaleValidationFailsOnWrongVictim(t *testing.T) {
	tc := machineSetScaleTestConfig(t)
	f := newFakeMachineAPI()
	f.deleteOldest = true
	oldest := f.machines[0].name

	err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite")

	assertErrorContains(t, err, "original machines ["+oldest+"] were deleted")
	// The MachineSet is already back at its size, so cleanup has only the
	// deletePolicy to restore and must not scale again.
	assertMachineSetRestored(t, f, "", 4, 3)
}

func TestMachineSetScaleValidationFailsWhenNewestMachineIsStuck(t *testing.T) {
	tc := machineSetScaleTestConfig(t)
	f := newFakeMachineAPI()
	f.neverGone = true

	err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite")

	assertErrorContains(t, err, "newest machines ["+fakeMachineSetName+"-3] are still being deleted")
	assertMachineSetRestored(t, f, "", 4, 3)
}

func TestMachineSetScaleValidationRestoresAfterFailedScaleUp(t *testing.T) {
	tc := machineSetScaleTestConfig(t)
	f := newFakeMachineAPI()
	f.neverReady = true
	initial := f.machineNames()

	err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite")

	assertErrorContains(t, err, "failed waiting for machineset "+fakeMachineSetName+" scale up")
	assertMachineSetRestored(t, f, "", 4, 3)
	if got := f.machineNames(); !slices.Equal(got, initial) {
		t.Errorf("machines after the failed scale-up are %v, want the original %v", got, initial)
	}
}

func TestMachineSetScaleValidationReportsCleanupFailure(t *testing.T) {
	tc := machineSetScaleTestConfig(t)
	f := newFakeMachineAPI()
	// Everything works until the validation takes deletePolicy=Newest off
	// again.
	f.rejectUpdate = func(ms *unstructured.Unstructured) error {
		policy, _, err := unstructured.NestedString(ms.Object, "spec", "deletePolicy")
		if err != nil || policy != newestPolicy {
			return errors.New("admission webhook denied the request")
		}
		return nil
	}

	err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite")

	assertErrorContains(t, err,
		"failed to restore machineset "+fakeMachineSetName,
		"failed to restore deletePolicy",
		"admission webhook denied the request",
	)
}

func TestMachineSetScaleValidationRefusesUnsettledMachineSet(t *testing.T) {
	tests := []struct {
		name     string
		unsettle func(f *fakeMachineAPI)
		wantErr  string
	}{
		{
			name:     "a machine is not ready",
			unsettle: func(f *fakeMachineAPI) { f.machines[2].ready, f.neverReady = false, true },
			wantErr:  "is not converged",
		},
		{
			name: "a machine is already being deleted",
			unsettle: func(f *fakeMachineAPI) {
				f.addMachine().deleting = true
				f.neverGone = true
			},
			wantErr: "has machines already being deleted: [" + fakeMachineSetName + "-3]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tc := machineSetScaleTestConfig(t)
			f := newFakeMachineAPI()
			tt.unsettle(f)

			err := ValidateMachineSetScaleWithDeletePolicyNewest(tc, f, "suite")

			assertErrorContains(t, err, tt.wantErr)
			if f.updateAttempts != 0 {
				t.Errorf("validation tried %d updates on a MachineSet it refused to scale, want none", f.updateAttempts)
			}
		})
	}
}

func TestUpdateMachineSetRetriesOnlyConflicts(t *testing.T) {
	msKey := types.NamespacedName{Name: fakeMachineSetName, Namespace: fakeMachineAPINamespace}
	setNewest := func(ms *unstructured.Unstructured) error {
		return unstructured.SetNestedField(ms.Object, newestPolicy, "spec", "deletePolicy")
	}

	t.Run("a conflict is retried from a fresh read", func(t *testing.T) {
		machineSetScaleTestConfig(t)
		f := newFakeMachineAPI()
		f.conflicts = 2

		if err := updateMachineSet(f, msKey, setNewest); err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if f.updateAttempts != 3 || f.policy() != newestPolicy {
			t.Errorf("got %d attempts and deletePolicy %q, want 3 attempts and Newest", f.updateAttempts, f.policy())
		}
	})

	t.Run("conflicts that do not stop are reported", func(t *testing.T) {
		machineSetScaleTestConfig(t)
		f := newFakeMachineAPI()
		f.conflicts = 100

		err := updateMachineSet(f, msKey, setNewest)

		if !apierrors.IsConflict(err) {
			t.Errorf("got error %v, want the conflict", err)
		}
		if f.updateAttempts != 5 {
			t.Errorf("got %d attempts, want 5", f.updateAttempts)
		}
	})

	t.Run("any other error is not retried", func(t *testing.T) {
		machineSetScaleTestConfig(t)
		f := newFakeMachineAPI()
		denied := errors.New("admission webhook denied the request")
		f.rejectUpdate = func(*unstructured.Unstructured) error { return denied }

		err := updateMachineSet(f, msKey, setNewest)

		if !errors.Is(err, denied) {
			t.Errorf("got error %v, want %v", err, denied)
		}
		if f.updateAttempts != 1 {
			t.Errorf("got %d attempts, want 1", f.updateAttempts)
		}
	})
}
