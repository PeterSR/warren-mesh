package daemon

import (
	"encoding/base64"
	"errors"
	"net/http"
	"regexp"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Program-created Secrets on store.sock (docs/store-api.md): a Program with
// `secrets: true` keeps random key material it made in a Secret sealed to
// this node alone, with the journal, fsync and snapshots of every object.

const (
	maxLocalSecretValues = 16
	maxLocalSecretBytes  = 64 << 10
)

type secretValuesPut struct {
	Values map[string]string `json:"values"`
}

func (s *secretValuesPut) Validate() error {
	if len(s.Values) == 0 || len(s.Values) > maxLocalSecretValues {
		return errors.New("values: 1 to 16 values")
	}
	return nil
}

// localSecretNameRE is what a Program may call its Secret. It has no hyphen,
// so the last hyphen of x-<program>-<name> is the separator and the mapping
// from (program, name) to the Secret's name is one to one: program a with b-c
// and program a-b with c would otherwise both be x-a-b-c.
var localSecretNameRE = regexp.MustCompile(`^[a-z0-9]+$`)

// localSecretName is the Secret behind a name a Program picked: x-<program>-<name>.
// It must be a Secret name, so a name that leaves it too long is refused.
func localSecretName(program, name string) (string, error) {
	full := "x-" + program + "-" + name
	if !localSecretNameRE.MatchString(name) {
		return "", errors.New("secret name: lower case letters and digits only (a hyphen is the separator)")
	}
	if err := object.ValidName(object.KindSecret, full); err != nil {
		return "", err
	}
	return full, nil
}

func (d *Daemon) storeSecretPut(w http.ResponseWriter, r *http.Request, role receive.StoreRole) {
	var req secretValuesPut
	// Base64 of at most 64 KiB, with the names and the JSON around it.
	if err := upgrade.ReadJSONLenient(r, 128<<10, &req); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	if err := d.node.Engine().StoreSecretAccess(role, receive.StoreWrite); err != nil {
		writeStoreError(w, err)
		return
	}
	full, err := localSecretName(role.Program, r.PathValue("name"))
	if err != nil {
		fail(w, 400, "bad-request", err)
		return
	}
	values := make(map[string][]byte, len(req.Values))
	defer func() { zeroValues(values) }()
	total := 0
	for n, enc := range req.Values {
		raw, err := base64.RawURLEncoding.Strict().DecodeString(enc)
		if err != nil {
			fail(w, 400, "bad-request", errors.New("value "+n+": base64url without padding"))
			return
		}
		if total += len(raw); total > maxLocalSecretBytes {
			fail(w, 400, "bad-request", errors.New("values: at most 64 KiB in total"))
			return
		}
		values[n] = raw
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	d.secretMu.Lock()
	v, err := d.sealSecret(full, &secretInput{Program: role.Program, Data: values})
	d.secretMu.Unlock()
	if err != nil {
		writeStoreError(w, err)
		return
	}
	spec, err := receive.ParseSecret(v)
	if err != nil {
		fail(w, 500, "internal", err)
		return
	}
	if rerr := d.reconcile(); rerr != nil {
		d.log.Warn("reconcile", "err", rerr)
	}
	upgrade.WriteJSON(w, 200, map[string]string{"name": full, "epoch": spec.Epoch})
}

func (d *Daemon) storeSecretGet(w http.ResponseWriter, r *http.Request, role receive.StoreRole) {
	if err := d.node.Engine().StoreSecretAccess(role, receive.StoreSecretRead); err != nil {
		writeStoreError(w, err)
		return
	}
	full, err := localSecretName(role.Program, r.PathValue("name"))
	if err != nil {
		fail(w, 400, "bad-request", err)
		return
	}
	v, err := d.ownSecret(full)
	if err != nil {
		fail(w, 500, "internal", err)
		return
	}
	if v == nil || v.Object.Metadata.Annotations[object.AnnBy] != receive.LocalSecretBy(role.Program) {
		fail(w, 404, "no-target", errors.New("no such Secret"))
		return
	}
	values, spec, err := d.openSecret(v)
	defer zeroValues(values)
	if err != nil {
		fail(w, 500, "internal", errors.New("the Secret cannot be opened"))
		return
	}
	enc := make(map[string]string, len(values))
	for n, raw := range values {
		enc[n] = base64.RawURLEncoding.EncodeToString(raw)
	}
	upgrade.WriteJSON(w, 200, map[string]any{"epoch": spec.Epoch, "values": enc})
}

func (d *Daemon) storeSecretDelete(w http.ResponseWriter, r *http.Request, role receive.StoreRole) {
	// The grant first, so a role without secrets learns nothing about names.
	if err := d.node.Engine().StoreSecretAccess(role, receive.StoreWrite); err != nil {
		writeStoreError(w, err)
		return
	}
	full, err := localSecretName(role.Program, r.PathValue("name"))
	if err != nil {
		fail(w, 400, "bad-request", err)
		return
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	v, err := d.node.Engine().DeleteLocalSecret(role, full)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	changes, err := d.afterLocal([]Change{d.localChange(v)}, nil)
	if err != nil {
		fail(w, 500, "reconcile", err)
		return
	}
	upgrade.WriteJSON(w, 200, changes[0])
}

// sweepLocalSecrets tombstones the program-created Secrets whose Program is
// gone, committed and staged alike (a Program that is only staged keeps its
// Secret). It runs in the same pass as sweepStatus.
func (d *Daemon) sweepLocalSecrets() {
	ps, err := d.programSet()
	if err != nil {
		d.log.Debug("program set for local secrets", "err", err)
		return
	}
	retired, err := d.node.Engine().SweepLocalSecrets(func(program string) bool {
		have, err := ps.has(program)
		return have || err != nil
	})
	if err != nil {
		d.log.Debug("retire local secrets", "err", err)
	}
	for _, name := range retired {
		d.log.Info("retired the Secret of a Program that is gone", "secret", name)
	}
}
