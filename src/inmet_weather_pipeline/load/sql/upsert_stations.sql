-- Um ano antigo não sobrescreve os dados do ano mais recente da estação.
INSERT INTO core.stations (
    station_code, name, uf, region, latitude, longitude, altitude, founded_on
)
VALUES (
    %(station_code)s, %(name)s, %(uf)s, %(region)s,
    %(latitude)s, %(longitude)s, %(altitude)s, %(founded_on)s
)
ON CONFLICT (station_code) DO UPDATE
SET name = EXCLUDED.name,
    uf = EXCLUDED.uf,
    region = EXCLUDED.region,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    altitude = EXCLUDED.altitude,
    founded_on = EXCLUDED.founded_on
WHERE NOT EXISTS (
    SELECT 1
    FROM core.source_files AS f
    WHERE f.station_code = EXCLUDED.station_code
      AND f.year > %(year)s
)
