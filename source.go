package recon

import "github.com/nischalpatel/recon/internal/core"

// Source yields records one at a time. Backend (SQL, S3, in-memory) is hidden.
// Under the EOD batch model the dataset is bounded; the loader drains a Source
// fully into an indexed snapshot.
type Source = core.Source
