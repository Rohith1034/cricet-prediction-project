
create or replace table cricket-project-497519.cricket_gold_tables.batter_stats (
  player_id String,
  batsmen String,
  team String,
  matches INT64,
  runs INT64,
  balls_faced INT64,
  dismissals INT64,
  sixes INT64,
  fours INT64,
  batting_avg FLOAT64,
  strike_rate FLOAT64,
  highest_score INT64
) as 
WITH
  first_level_agg AS (
    SELECT
      striker,
      sum(batter_runs) AS total_runs_in_match
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
    GROUP BY match_id, striker
  ),
  second_level_agg AS (
    SELECT
      striker,
      max(total_runs_in_match) AS highest_score
    FROM first_level_agg
    GROUP BY striker
  )

SELECT
  ANY_value(p.player_id) as player_id,
  s.striker,
  ANY_VALUE(p.team) as team,
  COUNT(DISTINCT match_id) AS total_matches,
  SUM(batter_runs) AS total_runs,
  COUNT(CASE WHEN extras_runs = 0 THEN ball_id END)
    AS total_balls_faced,
  COUNT(CASE WHEN player_out = s.striker THEN player_out END)
    AS total_dismissals,
  COUNT(CASE WHEN batter_runs = 6 THEN batter_runs END) AS total_sixes,
  COUNT(CASE WHEN batter_runs = 4 THEN batter_runs END) AS total_fours,
  ROUND(
    (
      SAFE_DIVIDE(
        SUM(batter_runs),
        COUNT(CASE WHEN player_out = s.striker THEN player_out END))),
    2) AS batting_avg,
  ROUND(
    (
      SAFE_DIVIDE(
        SUM(batter_runs),
        COUNT(
          CASE WHEN extras_runs = 0 THEN ball_id END)))
    * 100,
   2) AS strike_rate,
  MAX(s.highest_score) AS highest_score
FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball` b
LEFT JOIN second_level_agg s
  ON b.striker = s.striker
left join `cricket-project-497519.cricket_silver_tables.players` p
 on s.striker = p.player_name
GROUP BY s.striker
ORDER BY total_runs DESC;
