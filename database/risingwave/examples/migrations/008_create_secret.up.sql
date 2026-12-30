-- the meta backend requires RisingWave to be started with RW_SECRET_STORE_PRIVATE_KEY_HEX
CREATE SECRET card_api_key WITH (
    backend = 'meta'
) AS 'not-a-real-key';
