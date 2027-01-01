INSERT INTO core.source_files (
    file_id, station_code, year, source_path, name, latitude, longitude, altitude
)
VALUES (
    %(file_id)s, %(station_code)s, %(year)s, %(source_path)s,
    %(name)s, %(latitude)s, %(longitude)s, %(altitude)s
)
ON CONFLICT (file_id) DO UPDATE
SET station_code = EXCLUDED.station_code,
    year = EXCLUDED.year,
    source_path = EXCLUDED.source_path,
    name = EXCLUDED.name,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    altitude = EXCLUDED.altitude
