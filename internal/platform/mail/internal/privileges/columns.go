package privileges

const (
	DeliveryInsertColumns = `'delivery_id','delivery_key','source_kind','source_id','template_name','template_version','send_by'`
	DeliveryUpdateColumns = `'status','provider_name','provider_message_id','attempt_count','last_error_code','river_job_id','finalized_at'`
)
