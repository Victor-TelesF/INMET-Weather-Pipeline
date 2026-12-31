CREATE SCHEMA core;



CREATE TABLE core.stations (
    station_code TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    uf TEXT NOT NULL,
    region TEXT NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    altitude DOUBLE PRECISION,
    founded_on DATE,

    CHECK (station_code ~ '^[A-Z][0-9]{3}$'),
    CHECK (name != ''),
    CHECK (length(uf) = 2),
    CHECK (region IN ('N', 'NE', 'CO', 'SE', 'S')),
    CHECK (latitude BETWEEN -90 AND 90),
    CHECK (longitude BETWEEN -180 AND 180)
);


CREATE TABLE core.source_files (
    file_id TEXT PRIMARY KEY,
    station_code TEXT NOT NULL,
    year SMALLINT NOT NULL,
    source_path TEXT NOT NULL,
    name TEXT NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    altitude DOUBLE PRECISION,

    FOREIGN KEY (station_code) REFERENCES core.stations (station_code),
    CHECK (file_id = station_code || '_' || year::text),
    CHECK (name != ''),
    CHECK (latitude BETWEEN -90 AND 90),
    CHECK (longitude BETWEEN -180 AND 180)
);


CREATE TABLE core.observations (
    station_code TEXT,
    observed_at TIMESTAMPTZ,
    file_id TEXT NOT NULL,
    temp REAL,
    temp_max REAL,
    temp_min REAL,
    dew_point REAL,
    dew_point_max REAL,
    dew_point_min REAL,
    humidity SMALLINT,
    humidity_max SMALLINT,
    humidity_min SMALLINT,
    precip REAL,
    pressure REAL,
    pressure_max REAL,
    pressure_min REAL,
    radiation REAL,
    wind_dir SMALLINT,
    wind_speed REAL,
    wind_gust REAL,

    PRIMARY KEY (station_code, observed_at),
    FOREIGN KEY (station_code) REFERENCES core.stations (station_code),
    FOREIGN KEY (file_id) REFERENCES core.source_files (file_id),

    CHECK (starts_with(file_id, station_code || '_'))
);


CREATE INDEX ON core.observations USING brin (observed_at);


CREATE TABLE core.quarantine (
    file_id TEXT,
    observed_at TIMESTAMPTZ,
    variable TEXT,
    value REAL NOT NULL,
    rule TEXT,

    PRIMARY KEY (file_id, observed_at, variable, rule),
    FOREIGN KEY (file_id) REFERENCES core.source_files (file_id)
);


CREATE TABLE core.suspects (
    file_id TEXT,
    observed_at TIMESTAMPTZ,
    variable TEXT,
    value REAL NOT NULL,
    rule TEXT,

    PRIMARY KEY (file_id, observed_at, variable, rule),
    FOREIGN KEY (file_id) REFERENCES core.source_files (file_id)
);
