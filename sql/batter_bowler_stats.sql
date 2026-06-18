CREATE OR REPLACE TABLE `cricket-project-497519.cricket_gold_tables.batter_bowler_stats` (
  batter STRING,
  bowler STRING,
  innings INT64,
  balls_faced INT64,
  runs_scored INT64,
  dismissals INT64,
  batting_strike_rate FLOAT64,
  bowling_strike_rate FLOAT64,
  average FLOAT64
) as
SELECT
  striker as batter,
  bowler as bowler,
  COUNT(DISTINCT match_id) AS innings,
  COUNT(ball_id) AS balls_faced,
  SUM(batter_runs) AS runs_scored,
  COUNT(
    CASE
      WHEN
        wicket_kind IN (
          'caught', 'bowled', 'lbw', 'stumped', 'hit wicket',
          'caught and bowled')
        AND player_out = striker
        THEN 1
      END) AS dismissals,
  ROUND(SAFE_DIVIDE(SUM(batter_runs), COUNT(ball_id)) * 100, 2)
    AS batting_strike_rate,
  ROUND(
    SAFE_DIVIDE(
      COUNT(ball_id),
      COUNT(
        CASE
          WHEN
            wicket_kind IN (
              'caught', 'bowled', 'lbw', 'stumped', 'hit wicket',
              'caught and bowled')
            AND player_out = striker
            THEN 1
          END)),
    2) as bowling_strike_rate,
  ROUND(
    SAFE_DIVIDE(
      SUM(batter_runs),
      COUNT(
        CASE
          WHEN
            wicket_kind IN (
              'caught', 'bowled', 'lbw', 'stumped', 'hit wicket',
              'caught and bowled')
            AND player_out = striker
            THEN 1
          END)),
    2) AS average
FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
GROUP BY striker, bowler
ORDER BY runs_scored DESC, balls_faced DESC;
