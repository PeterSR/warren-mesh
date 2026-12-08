package receive

import (
	"errors"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// Program-created Secrets. A Program with a StoreAccess role that has
// `secrets: true` may create, read and delete Secrets of its own through
// store.sock. Each is sealed to this node only, lists the Program, and is
// annotated warren/by: local:<program>; that annotation is what makes it the
// Program's, so a Secret of the same name that an operator made is never
// touched. The host seals and opens (secret_create.go); the engine decides who
// may, and retires what no Program owns any more.

// LocalSecretBy is the warren/by annotation of the Secrets a Program made.
func LocalSecretBy(program string) string { return "local:" + program }

// localSecretProgram is the Program a Secret version belongs to, when it was
// made by a Program through the store API.
func localSecretProgram(v *object.Version) (string, bool) {
	if v == nil || v.Object.Kind != object.KindSecret {
		return "", false
	}
	return strings.CutPrefix(v.Object.Metadata.Annotations[object.AnnBy], "local:")
}

// StoreSecretAccess says whether the role may use program-created Secrets:
// mode StoreWrite for create and delete, StoreSecretRead for reading values.
// Both are refused once the node is leaving or left, and without secrets:
// true.
func (e *Engine) StoreSecretAccess(role StoreRole, mode StoreMode) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	grant, err := e.storeGrant(role, mode)
	if err == nil && !grant.Secrets {
		err = ErrStoreAccess
	}
	return err
}

// DeleteLocalSecret tombstones this node's Secret name if the role's Program
// made it. A Secret that is there but is not that Program's is refused
// (ErrStoreAccess) and nothing changes; none at all is store.ErrNotFound.
func (e *Engine) DeleteLocalSecret(role StoreRole, name string) (*object.Version, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	grant, err := e.storeGrant(role, StoreWrite)
	if err != nil {
		return nil, err
	}
	if !grant.Secrets {
		return nil, ErrStoreAccess
	}
	if err := e.canSign(); err != nil {
		return nil, err
	}
	id := object.Identity{Kind: object.KindSecret, Scope: e.Self(), Name: name}
	row, err := e.db.Version(id.Key(), e.Self())
	if err != nil {
		return nil, err
	}
	if row.Tomb {
		return nil, store.ErrNotFound
	}
	v, err := e.db.Blob(row.Digest)
	if err != nil {
		return nil, e.failed(err)
	}
	if v.Object.Metadata.Annotations[object.AnnBy] != LocalSecretBy(role.Program) {
		return nil, ErrStoreAccess
	}
	out, err := e.publish(v.Object, true)
	if err == nil && e.refusalsChanged {
		err = e.afterReceive()
	}
	return out, err
}

// SweepLocalSecrets tombstones the program-created Secrets of this node whose
// Program wanted says is gone, and returns their names. The engine cannot
// see staged Programs, so the host answers wanted for committed and staged
// ones alike (a Program that is only staged keeps its Secret).
func (e *Engine) SweepLocalSecrets(wanted func(program string) bool) ([]string, error) {
	e.mu.Lock()
	err := e.canSign()
	e.mu.Unlock()
	if err != nil {
		return nil, nil
	}
	rows, err := e.db.BySigner(e.Self())
	if err != nil {
		return nil, err
	}
	var gone []*object.Version
	for _, row := range rows {
		if row.Kind != object.KindSecret || row.Tomb {
			continue
		}
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return nil, err
		}
		if program, ok := localSecretProgram(v); ok && !wanted(program) {
			gone = append(gone, v)
		}
	}
	var retired []string
	var errs []error
	for _, v := range gone {
		if _, err := e.Publish(v.Object, true); err != nil {
			errs = append(errs, err)
			continue
		}
		retired = append(retired, v.Object.Metadata.Name)
	}
	slices.Sort(retired)
	return retired, errors.Join(errs...)
}
