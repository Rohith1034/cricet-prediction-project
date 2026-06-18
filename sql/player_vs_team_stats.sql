CREATE OR REPLACE TABLE `cricket-project-497519.cricket_gold_tables.player_vs_team_stats` AS

WITH batting_stats AS (
  SELECT
    striker AS player_name,
    bowling_team AS opposite_team,
    COUNT(DISTINCT match_id) AS batted_matches,
    SUM(batter_runs) AS batting_runs,
    COUNT(CASE
      WHEN wicket_kind IN ('caught', 'bowled', 'lbw', 'stumped', 'hit wicket', 'caught and bowled')
           AND player_out = striker
      THEN 1
    END) AS dismissals
  FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
  GROUP BY striker, bowling_team
),

bowling_stats AS (
  SELECT
    bowler AS player_name,
    batting_team AS opposite_team,
    COUNT(DISTINCT match_id) AS bowled_matches,
    COUNT(DISTINCT CONCAT(match_id, '_', `over`)) AS overs,
    COUNT(CASE
      WHEN wicket_kind IN ('caught', 'bowled', 'lbw', 'stumped', 'hit wicket', 'caught and bowled')
      THEN 1
    END) AS wickets,
    -- FIXED: Changed from total_runs to exclude fielding extras (byes/legbyes)
    SUM(batter_runs + COALESCE(wides, 0) + COALESCE(noballs, 0)) AS bowling_runs
  FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
  GROUP BY bowler, batting_team
)

SELECT
  COALESCE(ba.player_name, bo.player_name) AS player_name,
  COALESCE(ba.opposite_team, bo.opposite_team) AS opposite_team,

  -- Batting Metrics
  COALESCE(ba.batted_matches, 0) AS batted_matches,
  COALESCE(ba.batting_runs, 0) AS batting_runs,
  COALESCE(ba.dismissals, 0) AS dismissals,
  
  -- FIXED: If they have runs but 0 dismissals, they are Not Out. Their average is their total runs.
  -- If they haven't scored runs and have 0 dismissals, they are a pure bowler (Average = 0.0).
  CASE 
    WHEN COALESCE(ba.dismissals, 0) = 0 THEN ROUND(CAST(COALESCE(ba.batting_runs, 0) AS FLOAT64), 2)
    ELSE ROUND(SAFE_DIVIDE(COALESCE(ba.batting_runs, 0), COALESCE(ba.dismissals, 0)), 2)
  END AS batting_avg,

  -- Bowling Metrics
  COALESCE(bo.bowled_matches, 0) AS bowled_matches,
  COALESCE(bo.overs, 0) AS overs,
  COALESCE(bo.wickets, 0) AS wickets,
  COALESCE(bo.bowling_runs, 0) AS bowling_runs,
  ROUND(SAFE_DIVIDE(COALESCE(bo.bowling_runs, 0), COALESCE(bo.wickets, 0)), 2) AS bowling_avg

FROM batting_stats ba
FULL OUTER JOIN bowling_stats bo
  ON ba.player_name = bo.player_name
  AND ba.opposite_team = bo.opposite_team;