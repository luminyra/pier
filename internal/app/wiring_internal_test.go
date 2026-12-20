package app

import (
	"errors"
	"testing"

	"github.com/luminyra/pier/internal/config"
)

// A configuration that one part refuses switches no part, even one that
// prepared before it.
func TestApplyAllIsAllOrNothing(t *testing.T) {
	var applied []string
	part := func(name string, err error) func(*config.Config) (func(), error) {
		return func(*config.Config) (func(), error) {
			if err != nil {
				return nil, err
			}
			return func() { applied = append(applied, name) }, nil
		}
	}
	refused := errors.New("bad secret")
	if err := applyAll(&config.Config{}, part("webhooks", nil), part("gateway", refused)); !errors.Is(err, refused) {
		t.Fatalf("err %v", err)
	}
	if len(applied) != 0 {
		t.Fatalf("applied %v after a refusal", applied)
	}
	if err := applyAll(&config.Config{}, part("gateway", nil), part("webhooks", nil)); err != nil {
		t.Fatal(err)
	}
	if len(applied) != 2 {
		t.Fatalf("applied %v", applied)
	}
}
