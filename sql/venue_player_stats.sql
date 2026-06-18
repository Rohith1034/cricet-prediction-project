CREATE OR REPLACE TABLE `cricket-project-497519.cricket_gold_tables.venue_player_stats` (
  venue STRING,
  player STRING,
  batted_matches INT64,
  batting_runs INT64,
  dismissals INT64,
  batting_avg FLOAT64,
  bowled_matches INT64,
  overs INT64,
  wickets INT64,
  bowling_runs INT64,
  bowling_avg FLOAT64
) as
WITH
  batting_stas AS (
    SELECT
      venue,
      striker,
      COUNT(DISTINCT match_id) AS batted_matches,
      SUM(batter_runs) AS batting_runs,
      COUNT(
        CASE
          WHEN
            wicket_kind IN (
              'caught', 'bowled', 'lbw', 'stumped', 'hit wicket',
              'caught and bowled')
            AND player_out = striker
            THEN 1
          END) AS dismissals
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
    GROUP BY venue, striker
  ),
  bowling_stats AS (
    SELECT
      venue,
      bowler,
      COUNT(DISTINCT match_id) AS bowled_matches,
      COUNT(DISTINCT CONCAT(match_id, '_', `over`)) AS overs,
      COUNT(
        CASE
          WHEN
            wicket_kind IN (
              'caught', 'bowled', 'lbw', 'stumped', 'hit wicket',
              'caught and bowled')
            THEN 1
          END) AS wickets,
      SUM(total_runs) AS bowling_runs
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
    GROUP BY venue, bowler
  )
SELECT
  COALESCE(ba.venue, bo.venue) AS venue,
  COALESCE(ba.striker, bo.bowler) AS player,
  COALESCE(ba.batted_matches, 0) AS batted_matches,
  COALESCE(ba.batting_runs, 0) AS batting_runs,
  COALESCE(ba.dismissals,0) AS dismissals,
  ROUND(
    SAFE_DIVIDE(COALESCE(ba.batting_runs, 0), COALESCE(ba.dismissals, 0)), 2)
    AS batting_avg,
  COALESCE(bo.bowled_matches, 0) AS bowled_matches,
  COALESCE(bo.overs, 0) AS overs,
  COALESCE(bo.wickets, 0) AS wickets,
  COALESCE(bo.bowling_runs, 0) AS bowling_runs,
  ROUND(SAFE_DIVIDE(COALESCE(bo.bowling_runs, 0), COALESCE(bo.wickets, 0)), 2)
    AS bowling_avg
FROM batting_stas ba
FULL OUTER JOIN bowling_stats bo
  ON bo.bowler = ba.striker AND bo.venue = ba.venue
ORDER BY batting_runs DESC, wickets DESC;
