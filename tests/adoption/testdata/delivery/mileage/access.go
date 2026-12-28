package mileage

import "example.com/backend/internal/platform/postgres"

var Trips = postgres.TableAccess{Table: "app.trips", Select: true, Insert: true, Update: []string{"metres"}}
