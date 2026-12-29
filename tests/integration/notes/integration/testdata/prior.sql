INSERT INTO app.note (space_id, id, title, revision, subtitle)
VALUES (1, 80, 'prior', 8, 'legacy');

INSERT INTO app.edit (space_id, actor, op, note_id, expected, title)
VALUES (1, 7, '00000050-4c17-41d9-bc14-c391a1c99901', 80, 7, 'prior');
