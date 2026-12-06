CREATE TABLE ex_rim_slots (
    namespace bytea NOT NULL CHECK (octet_length(namespace) > 0),
    relationship_key bytea NOT NULL CHECK (octet_length(relationship_key) > 0),
    phase text NOT NULL CHECK (phase IN ('idle', 'pending', 'active')),
    generation bigint NOT NULL CHECK (generation > 0),
    revision bigint NOT NULL CHECK (revision > 0),
    PRIMARY KEY (namespace, relationship_key)
);
