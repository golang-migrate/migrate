-- RisingWave validates the schema registry while creating the connection (GET /config must return JSON).
-- The tests serve a fake schema registry on the Docker host, port 18081.
-- The quoted, mixed case name makes sure Drop quotes the names it drops.
CREATE CONNECTION "SchemaRegistry" WITH (
    type = 'schema_registry',
    schema.registry = 'http://host.docker.internal:18081'
);
