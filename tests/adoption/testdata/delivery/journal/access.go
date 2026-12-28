package journal

import "example.com/backend/internal/platform/postgres"

var Moves = postgres.TableAccess{Table: "app.moves", Insert: true}
