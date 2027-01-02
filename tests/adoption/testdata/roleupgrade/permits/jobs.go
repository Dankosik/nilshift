package permits

import "github.com/riverqueue/river"

type FulfillPermitArgs struct {
	TenantID string `json:"tenant_id"`
	PermitID string `json:"permit_id"`
	Code     string `json:"code"`
}

func (FulfillPermitArgs) Kind() string { return "fulfill_permit_v1" }

func (FulfillPermitArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: "permits"}
}
