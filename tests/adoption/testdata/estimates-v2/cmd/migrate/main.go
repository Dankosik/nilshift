package main

import "embed"

//go:embed migrations/00001_river.sql migrations/00002_enqueue_app.sql migrations/00003_estimates.sql migrations/00004_management.sql migrations/00005_receipts.sql
var files embed.FS

func main() {
	management(files).Main()
}
