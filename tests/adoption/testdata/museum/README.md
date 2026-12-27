# Exhibition titles

The editor route identifies a globally unique exhibition. The museum comes from that exhibition. A verified identity can edit titles in several museums. Each museum assigns its own stable editor identity. Keep both identities and exhibition identifiers reserved through the recovery window.

The client retains its exact title, language, reviewed revision and request key for 24 hours. An accepted edit advances one revision and queues a message to the current curator. On a lost response, retry only that decision under the same museum and editor within the window. An earlier save can be recovered after later edits. Read the primary before making another change. Review stale drafts and use a new key for a new decision.

Retain receipts independently of completed jobs. After uncertain database recovery, suspend automatic replays and mail submission until the owner reconciles receipts, obligations and evidence of provider acceptance. Replacing a binary cannot undo a message. The worker has 15 minutes to submit, subject to recipient eligibility and the provider's duplicate protection. A notice links to the exhibition and makes no claim about the current title or final delivery.

Public readers only see the published projection. A title may lag, including after a late fill. Copies live for one minute from insertion. Publication is checked again on every response. Disable Valkey by deploying the reader without cache support. Rotate the source history identifier whenever restoring or replacing the database.

Allow four database sessions per web replica. With two editor and two display replicas, a full overlap consumes 32 sessions. Two overlapping mail workers with eight connections each, one migrator and two operator connections bring the budget to 51. A display replica permits one shared load and three subscribers. Two replicas may load the same title twice, or four times during replacement. Publication checks use separate queries.
