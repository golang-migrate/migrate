-- datagen is a built-in connector, the source needs no external system
CREATE SOURCE card_events (event_id INT) WITH (
    connector = 'datagen',
    fields.event_id.kind = 'sequence',
    fields.event_id.start = '1',
    fields.event_id.end = '10',
    datagen.rows.per.second = '1'
) FORMAT PLAIN ENCODE JSON;
