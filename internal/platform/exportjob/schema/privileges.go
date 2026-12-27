package schema

const (
	ProducerInsertColumns = `'export_id','tenant_id','user_id','intent_version','input','river_job_id'`
	WorkerUpdateColumns   = `'status','generation','lease_until','snapshot_at','finalized_at','expires_at',
    'result_bytes','size_bytes','cleaned_at','failure_code'`
)
