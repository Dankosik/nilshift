package access

import "example.com/backend/internal/platform/service/budget"

func Writes() budget.Write { return budget.DefaultWrite() }
