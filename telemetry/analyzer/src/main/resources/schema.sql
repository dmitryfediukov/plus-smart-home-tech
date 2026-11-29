CREATE TABLE IF NOT EXISTS hubs (
    id VARCHAR PRIMARY KEY,
    snapshot BYTEA
);

CREATE TABLE IF NOT EXISTS scenarios (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hub_id VARCHAR NOT NULL REFERENCES hubs(id),
    name VARCHAR NOT NULL,
    UNIQUE (hub_id, name)
);

CREATE TABLE IF NOT EXISTS sensors (
    id VARCHAR PRIMARY KEY,
    hub_id VARCHAR NOT NULL REFERENCES hubs(id),
    type VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS conditions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type VARCHAR NOT NULL,
    operation VARCHAR NOT NULL,
    value INTEGER
);

CREATE TABLE IF NOT EXISTS actions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type VARCHAR NOT NULL,
    value INTEGER
);

CREATE TABLE IF NOT EXISTS scenario_conditions (
    scenario_id BIGINT REFERENCES scenarios(id) ON DELETE CASCADE,
    sensor_id VARCHAR REFERENCES sensors(id),
    condition_id BIGINT REFERENCES conditions(id) ON DELETE CASCADE,
    PRIMARY KEY (scenario_id, sensor_id, condition_id)
);

CREATE TABLE IF NOT EXISTS scenario_actions (
    scenario_id BIGINT REFERENCES scenarios(id) ON DELETE CASCADE,
    sensor_id VARCHAR REFERENCES sensors(id),
    action_id BIGINT REFERENCES actions(id) ON DELETE CASCADE,
    PRIMARY KEY (scenario_id, sensor_id, action_id)
);

CREATE INDEX IF NOT EXISTS scenario_conditions_sensor_idx ON scenario_conditions(sensor_id);
CREATE INDEX IF NOT EXISTS scenario_actions_sensor_idx ON scenario_actions(sensor_id);

CREATE OR REPLACE FUNCTION check_hub_id() RETURNS TRIGGER AS '
BEGIN
    IF (SELECT hub_id FROM scenarios WHERE id = NEW.scenario_id)
        IS DISTINCT FROM (SELECT hub_id FROM sensors WHERE id = NEW.sensor_id) THEN
        RAISE EXCEPTION ''Scenario and sensor belong to different hubs'';
    END IF;
    RETURN NEW;
END;
' LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER scenario_conditions_hub_check
BEFORE INSERT OR UPDATE ON scenario_conditions
FOR EACH ROW EXECUTE FUNCTION check_hub_id();

CREATE OR REPLACE TRIGGER scenario_actions_hub_check
BEFORE INSERT OR UPDATE ON scenario_actions
FOR EACH ROW EXECUTE FUNCTION check_hub_id();

CREATE TABLE IF NOT EXISTS snapshot_offsets (
    stream_key VARCHAR PRIMARY KEY,
    processed_offset BIGINT NOT NULL
);
