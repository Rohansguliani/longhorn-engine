package controller

import (
	"strings"
	"sync"

	"github.com/longhorn/longhorn-engine/pkg/types"
)

type MultiSyncer struct {
	syncers []types.Syncer
}

type MultiSyncerError struct {
	Errors []error
}

func (m *MultiSyncerError) Error() string {
	errs := []string{}
	for _, err := range m.Errors {
		if err != nil {
			errs = append(errs, err.Error())
		}
	}

	switch len(errs) {
	case 0:
		return "Unknown"
	case 1:
		return errs[0]
	default:
		return strings.Join(errs, "; ")
	}
}

func (m *MultiSyncer) Sync() error {
	errs := make([]error, len(m.syncers))
	wg := sync.WaitGroup{}

	for i, s := range m.syncers {
		wg.Add(1)
		go func(index int, s types.Syncer) {
			if err := s.Sync(); err != nil {
				errs[index] = err
			}
			wg.Done()
		}(i, s)
	}

	wg.Wait()

	for i := range errs {
		if errs[i] != nil {
			return &MultiSyncerError{
				Errors: errs,
			}
		}
	}

	return nil
}
