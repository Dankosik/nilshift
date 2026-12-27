import createClient from "openapi-fetch";
import type { paths } from "./invitations.js";
import type { paths as mailPaths } from "./invitations-jobs.js";
import type { paths as notePaths } from "./notes.js";

const client = createClient<paths>();
const body = { email: "alex@example.test" };
const params = { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
client.POST("/v1/invitations", { params, body });
// @ts-expect-error The Idempotency-Key header is required.
client.POST("/v1/invitations", { body });
// @ts-expect-error Email must be a string.
client.POST("/v1/invitations", { params, body: { email: 123 } });

const mail = createClient<paths & mailPaths>();
const route = "/v1/invitations/{id}/resends";
const resend = { ...params, path: { id: crypto.randomUUID() } };
mail.POST(route, { params: resend });
// @ts-expect-error The common API has no local mail operations.
client.POST(route, { params: resend });
// @ts-expect-error Resending accepts no body.
mail.POST(route, { params: resend, body: {} });
// @ts-expect-error Resending requires the invitation ID.
mail.POST(route, { params });
// @ts-expect-error Resending requires an operation key.
mail.POST(route, { params: { path: resend.path } });

const notes = createClient<notePaths>();
const rename = "/v2/notes/{id}/rename";
const edit = { ...params, path: { id: "42" } };
const change = { expected: "9007199254740993", title: "Published" };
notes.POST(rename, { params: edit, body: change });
// @ts-expect-error Rename requires the note ID.
notes.POST(rename, { params, body: change });
// @ts-expect-error Rename requires an operation key.
notes.POST(rename, { params: { path: edit.path }, body: change });
// @ts-expect-error Rename requires the reviewed revision.
notes.POST(rename, { params: edit, body: { title: change.title } });
// @ts-expect-error Rename requires a title.
notes.POST(rename, { params: edit, body: { expected: change.expected } });
// @ts-expect-error Revisions are decimal strings.
notes.POST(rename, { params: edit, body: { ...change, expected: 7 } });

import type { paths as bookingPaths } from "./booking.js";
import type { paths as officePaths } from "./booking-internal-ownerapi.js";
import type { paths as uploadPaths } from "./attachments.js";

const portal = createClient<bookingPaths>();
portal.POST("/v1/reservations", { params, body: { room: "A" } });
portal.GET("/v1/reservations/{id}", { params: { path: resend.path } });
// @ts-expect-error
portal.GET("/v1/reservations");
// @ts-expect-error
portal.GET("/v1/reservations/count");
const office = createClient<officePaths>();
office.GET("/v1/reservations");
office.GET("/v1/reservations/count");
createClient<uploadPaths>().GET("/v1/uploads/{uploadID}", { params: { path: { uploadID: crypto.randomUUID() } } });
