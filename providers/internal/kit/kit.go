// Copyright (c) 2026. MIT License - see LICENSE file for details.

// Package kit is the lifecycle framework every provider shares: the durable
// journal, its garbage-collection protection, the workspace reconcile pass,
// and admission checks. A provider supplies only its native effects.
package kit

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"slices"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ErrPending stops a sequence of steps whose next one waits on the backend.
// It is progress, not failure: Settled turns it into success.
var ErrPending = errors.New("waiting for the backend")

// Step is one retry-safe stage of a lifecycle operation. It returns nil when
// the stage is complete, ErrPending while it is not, or the failure.
type Step func(context.Context) error

// Run performs steps in order until one is incomplete or fails.
func Run(ctx context.Context, steps ...Step) error {
	for _, step := range steps {
		if err := step(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Settled reports a sequence's failure, treating a pending step as success.
func Settled(err error) error {
	if errors.Is(err, ErrPending) {
		return nil
	}
	return err
}

// Retry repeats an operation whose optimistic-lock write lost a race. An
// operation must reread everything it decides on.
func Retry(operation func() error) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, operation)
}

// Digest is the canonical SHA-256 form used by every durable proof.
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ObjectName derives a fixed-length object name from an exact identity.
func ObjectName(prefix, identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return prefix + hex.EncodeToString(sum[:20])
}

// RandomID returns 128 random bits. rand.Read never fails.
func RandomID() string {
	var nonce [16]byte
	_, _ = rand.Read(nonce[:])
	return hex.EncodeToString(nonce[:])
}

// Find reads an object that may be absent.
func Find(ctx context.Context, c client.Reader, key client.ObjectKey, object client.Object) (bool, error) {
	err := c.Get(ctx, key, object)
	return err == nil, client.IgnoreNotFound(err)
}

// CreateRejected reports a create the API server definitively refused, so no
// object exists. A timeout or transport failure leaves the outcome unresolved.
func CreateRejected(err error) bool {
	return apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err) ||
		apierrors.IsUnauthorized(err) || apierrors.IsNotFound(err) || apierrors.IsTooManyRequests(err)
}

// PatchStatus publishes status against the exact version it was derived from.
func PatchStatus(ctx context.Context, c client.Client, before, after client.Object) error {
	return sdk.PatchStatus(ctx, c, before, after)
}

// WorkspaceKey names the workspace an allocation belongs to.
func WorkspaceKey(key sdk.AllocationKey) types.NamespacedName {
	return types.NamespacedName{Namespace: key.Namespace, Name: key.Name}
}

// KeyOf is the allocation key of one exact workspace and provider lifetime.
func KeyOf(workspace *api.ExecutionWorkspace) sdk.AllocationKey {
	return sdk.AllocationKey{Namespace: workspace.Namespace, Name: workspace.Name, WorkspaceUID: workspace.UID, ProviderUID: workspace.Spec.ProviderBinding.UID}
}

// Workspace reads the exact workspace lifetime a key is bound to.
func Workspace(ctx context.Context, c client.Reader, key sdk.AllocationKey) (*api.ExecutionWorkspace, error) {
	workspace := &api.ExecutionWorkspace{}
	if err := c.Get(ctx, WorkspaceKey(key), workspace); err != nil {
		return nil, err
	}
	if KeyOf(workspace) != key {
		return nil, sdk.ErrStaleIdentity
	}
	return workspace, nil
}

func workspaceOwner(key sdk.AllocationKey) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "ExecutionWorkspace", Name: key.Name, UID: key.WorkspaceUID}}
}

// AllDelete is the only disposition policy production backends implement.
func AllDelete(policy api.ExecutionWorkspaceDeletionPolicy) bool {
	return policy == api.ExecutionWorkspaceDeletionPolicy{
		ProviderResources: api.WorkspaceDeletionActionDelete,
		PersistentVolumes: api.WorkspaceDeletionActionDelete,
		Checkpoints:       api.WorkspaceDeletionActionDelete,
	}
}

// RuntimeNamespace is where an admitted runtime's Pod belongs.
func RuntimeNamespace(request sdk.WorkloadRequest) string {
	if request.Runtime != nil && request.Runtime.Template.Namespace != "" {
		return request.Runtime.Template.Namespace
	}
	return request.Key.Namespace
}

// Empty returns a new zero object of the same kind. Reads must never decode
// into a populated object: absent map entries would survive.
func Empty[T client.Object](object T) T {
	empty, _ := reflect.TypeAssert[T](reflect.New(reflect.TypeOf(object).Elem()))
	return empty
}

// Present reports that every recorded identity is set.
func Present[T ~string](values ...T) bool { return !slices.Contains(values, "") }
