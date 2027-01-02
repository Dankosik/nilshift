package enqueue

import "errors"

// ErrAccess indicates that a required River database privilege check failed.
var ErrAccess = errors.New("job_access_check_failed")
