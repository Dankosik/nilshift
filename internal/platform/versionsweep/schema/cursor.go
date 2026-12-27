package schema

const (
	StandardTable    = "app.version_scan"
	AttachmentTable  = "app.attachment_scan"
	UpdateColumnsSQL = "'revision','deleting','key_marker','version_marker','completed_at'"
	ColumnCountSQL   = "6"
)
