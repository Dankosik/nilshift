package proc

import (
	"errors"
	"fmt"
	"io"
)

func ReportFailure(w io.Writer, name string, err error, classify func(error) (phase, cause string)) {
	phase, cause := classify(err)
	cleanup := ""
	if failure, ok := errors.AsType[*StartupError](err); ok {
		_, secondary := classify(failure.Cleanup)
		cleanup = " cleanup=" + secondary
	}
	_, _ = fmt.Fprintf(w, "%s phase=%s outcome=failed cause=%s%s\n", name, phase, cause, cleanup)
}
