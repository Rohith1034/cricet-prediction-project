CREATE OR REPLACE TABLE `cricket-project-497519.cricket_gold_tables.venue_stats`(
  venue STRING,
  matches INT64,
  avg_first_innings_score FLOAT64,
  avg_second_innings_score FLOAT64,
  chasing_win_percentage FLOAT64,
  batting_first_win_percentage FLOAT64)
AS
WITH
  first_level_agg AS (
    SELECT
      venue,
      match_id,
      SUM(CASE WHEN innings = 1 THEN total_runs END) AS first_innings_score,
      SUM(CASE WHEN innings = 2 THEN total_runs END) AS second_innings_score
    FROM cricket-project-497519.cricket_silver_tables.ball_by_ball
    GROUP BY venue, match_id
  ),
  second_level_agg AS (
    SELECT
      venue,
      ROUND(avg(first_innings_score), 2) AS avg_first_innings_score,
      ROUND(avg(second_innings_score), 2) AS avg_second_innings_score
    FROM first_level_agg
    GROUP BY venue
  ),
  third_level_agg AS (
    SELECT
      venue,
      COUNT(DISTINCT match_id) total_matches,
      ROUND(
        SAFE_DIVIDE(
          COUNT(CASE WHEN result = "Won by chasing team" THEN 1 END),
          COUNT(DISTINCT match_id))
          * 100,
        2) AS chasing_win_percentage,
      ROUND(
        SAFE_DIVIDE(
          COUNT(
            CASE
              WHEN
                result != "Tie"
                AND result != "No Result"
                AND result != "Won by chasing team"
                THEN 1
              END),
          COUNT(DISTINCT match_id))
          * 100,
        2) AS batting_first_win_percentage
    FROM `cricket-project-497519.cricket_silver_tables.matches`
    GROUP BY venue
  )
SELECT
  s.venue,
  t.total_matches AS matches,
  s.avg_first_innings_score,
  s.avg_second_innings_score,
  t.chasing_win_percentage,
  t.batting_first_win_percentage
FROM second_level_agg s
LEFT JOIN third_level_agg t
  ON s.venue = t.venue
