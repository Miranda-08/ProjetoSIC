-- Panel 1: Current leaderboard (one row per athlete, latest state only)
SELECT pos, athlete_id, total_x10, best_x10, rides_counted
FROM (
  SELECT pos, athlete_id, total_x10, best_x10, rides_counted,
         ROW_NUMBER() OVER (PARTITION BY athlete_id ORDER BY time DESC) AS rn
  FROM leaderboard
) t
WHERE rn = 1
ORDER BY pos ASC;

-- Panel 2A: Heart rate (raw telemetry) of one selected athlete ($athlete)
SELECT time, hr_bpm
FROM athlete_telemetry
WHERE athlete_id = '$athlete'
ORDER BY time ASC;

-- Panel 2B: 30 s window maximum heart rate of the same selected athlete ($athlete)
SELECT time, hr_max
FROM athlete_window
WHERE athlete_id = '$athlete' AND "count" > 0
ORDER BY time ASC;

-- Panel 3: Significant wave height (buoy b01)
SELECT time, hs_m
FROM buoy_conditions
ORDER BY time ASC;

-- Panel 4: Number of late events per athlete
SELECT athlete_id, COUNT(*) AS late_events
FROM late_event
GROUP BY athlete_id
ORDER BY late_events DESC, athlete_id ASC;