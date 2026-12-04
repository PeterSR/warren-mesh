package receive

import (
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

func (e *Engine) checkChildLimit(name string) error {
	rows, err := e.db.ByKind(object.KindChild)
	if err != nil {
		return err
	}
	id := object.Identity{Kind: object.KindChild, Name: name, Scope: e.Self()}
	count := 0
	for _, row := range rows {
		if row.Tomb || row.Signer != e.Self() {
			continue
		}
		child, err := object.ParseKey(row.Key)
		if err != nil {
			return err
		}
		if child.Scope != e.Self() {
			continue
		}
		if row.Key == id.Key() {
			return nil
		}
		count++
	}
	if count >= object.MaxChildren {
		return store.ErrLimit
	}
	return nil
}
