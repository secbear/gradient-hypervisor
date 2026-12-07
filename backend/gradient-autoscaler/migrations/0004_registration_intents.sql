CREATE TABLE worker_registration_intent (
    launch_id TEXT PRIMARY KEY NOT NULL REFERENCES launch(id) ON DELETE CASCADE,
    intent    TEXT NOT NULL,
    handoff   TEXT NOT NULL DEFAULT 'unpublished' CHECK (
        handoff IN ('unpublished', 'publishing', 'publishing_secret', 'cleaning_pod', 'pod_delete_accepted', 'retiring')
    ),
    publication_target BLOB,
    pod_uid TEXT CHECK (pod_uid IS NULL OR (publication_target IS NOT NULL AND length(trim(pod_uid)) > 0)),
    secret_uid TEXT CHECK (secret_uid IS NULL OR (handoff = 'publishing_secret' AND length(trim(secret_uid)) > 0)),
    CHECK (handoff NOT IN ('publishing_secret', 'cleaning_pod', 'pod_delete_accepted') OR pod_uid IS NOT NULL),
    CHECK (
        (handoff NOT IN ('unpublished', 'retiring') AND typeof(publication_target) = 'blob' AND length(publication_target) = 32)
        OR (handoff IN ('unpublished', 'retiring') AND publication_target IS NULL)
    )
);
