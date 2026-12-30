-- blackhole is a built-in connector that discards all rows, the sink needs no external system
CREATE SINK fraud_alerts_sink FROM fraud_alerts WITH (
    connector = 'blackhole'
);
