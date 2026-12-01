[data-dictionary.md](https://github.com/user-attachments/files/35691520/data-dictionary.md)
# Data dictionary: gold layer (`lh_gold`)

## fact_departure
One row per scheduled departure from a tracked station. Loaded incrementally (watermark on `last_seen_at` + MERGE).

| Column | Type | Description |
|---|---|---|
| departure_id | string | Unique ID of the departure, from the iRail `departureConnection` URL. Primary key |
| date_key | int | Scheduled departure date (local), `yyyyMMdd`. → `dim_date` |
| time_key | int | Scheduled departure time (local), `hour*100 + minute`. → `dim_time` |
| station_id | string | Departure station. → `dim_station` |
| destination_station_id | string | Final destination of the train |
| train_category | string | Train type code, e.g. `IC`, `S`, `L`, `ECD`. → `dim_train_type` |
| train_line | string | Line or vehicle type as reported by iRail |
| train_name | string | Train identifier, e.g. `IC 3205` |
| scheduled_departure_local | timestamp | Scheduled departure, Europe/Brussels time |
| expected_departure_local | timestamp | Scheduled departure plus delay |
| delay_seconds | int | Last observed delay before departure, in seconds |
| delay_minutes | decimal | `delay_seconds / 60`, rounded to 0.1 |
| is_on_time | boolean | Under 1 minute late and not cancelled |
| is_cancelled | boolean | Reported as cancelled (likely undercounted) |
| platform_changed | boolean | Departed from a different platform than planned |
| is_extra | boolean | Extra (unplanned) train |
| occupancy | string | Expected occupancy as reported by iRail |
| first_seen_at | timestamp | First time this departure appeared in a liveboard snapshot (UTC) |
| last_seen_at | timestamp | Last time it appeared; the values in this row come from that snapshot (UTC) |

## dim_date
One row per day, 2026-01-01 to 2027-12-31. Built by `nb_build_calendar_dims`.

| Column | Type | Description |
|---|---|---|
| date_key | int | `yyyyMMdd`. Primary key |
| date | date | The date |
| year, quarter, month, day_of_month | int | Calendar parts |
| month_name | string | January … December (sorted by `month`) |
| day_of_week | int | 1 = Monday … 7 = Sunday |
| day_name | string | Monday … Sunday (sorted by `day_of_week`) |
| is_weekend | boolean | Saturday or Sunday |
| is_public_holiday | boolean | Belgian public holiday |
| holiday_name | string | Name of the holiday, if any |

## dim_time
One row per minute of the day (1,440 rows).

| Column | Type | Description |
|---|---|---|
| time_key | int | `hour*100 + minute`. Primary key |
| hour, minute | int | Time parts |
| time_label | string | `HH:MM` |
| minute_of_day | int | 0–1439 |
| day_part | string | Night (<06:00), Morning peak (06–09), Daytime (09–16), Evening peak (16–19), Evening (19+) |
| is_peak | boolean | Morning or evening peak |

## dim_station
All stations known to iRail, refreshed daily. SCD type 1.

| Column | Type | Description |
|---|---|---|
| station_id | string | iRail station ID, e.g. `BE.NMBS.008813003`. Primary key |
| station_name | string | English name |
| station_name_local | string | Local (Dutch/French) name |
| latitude, longitude | double | Coordinates |
| station_role | string | Hub, City, Regional, or "Destination only" for untracked stations |
| province, region | string | Location (tracked stations only) |
| is_tracked | boolean | One of the 13 stations whose departures are collected |

## dim_train_type
One row per train category seen in the data.

| Column | Type | Description |
|---|---|---|
| train_category | string | Code, e.g. `IC`. Primary key |
| description | string | Readable name, e.g. Intercity; "Other" if unknown |
| is_international | boolean | Cross-border service (ICE, TGV, EuroCity, …) |
| is_rail | boolean | False for replacement buses; the report filters these out |

## dq_results
One row per data-quality check per run. Written by `nb_dq_checks`.

| Column | Type | Description |
|---|---|---|
| run_at | timestamp | When the checks ran (UTC) |
| layer | string | `silver` or `gold` |
| check_name | string | Readable name of the check |
| failing_rows | long | Number of rows that broke the rule (0 = pass) |
| passed | boolean | `failing_rows == 0` |
