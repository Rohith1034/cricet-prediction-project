CREATE OR REPLACE TABLE `cricket-project-497519.cricket_gold_tables.bowler_stats`(
  player_id STRING,
  team STRING,
  bowler String,
  matches INT64,
  overs INT64,
  balls_bowled INT64,
  runs_conceded INT64,
  wickets INT64,
  economy Float64,
  average Float64,
  strike_rate Float64,
  best_figures String,
  `4W` INT64,
  `5W` INT64
  )
AS
WITH
  first_level_agg AS (
    SELECT
      match_id,
      bowler,
      COUNT(
        CASE
          WHEN
            wicket_kind = 'caught'
            OR wicket_kind = "bowled"
            OR wicket_kind = "lbw"
            OR wicket_kind = "stumped"
            OR wicket_kind = "hit wicket"
            OR wicket_kind = "caught and bowled"
            THEN wicket_kind
          END) AS wickets,
      sum(total_runs) AS runs_conceded,
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
    GROUP BY match_id, bowler
  ),
  second_level_agg AS (
    SELECT
      bowler,
      match_id,
      wickets,
      runs_conceded,
      ROW_NUMBER()
        OVER (
          PARTITION BY bowler
          ORDER BY
            wickets DESC,  -- Rule 1: Most wickets first
            runs_conceded ASC  -- Rule 2: Fewest runs first (tie-breaker)
        ) AS rn
    FROM first_level_agg
  ),
  third_level_agg AS (
    SELECT
      bowler,
      match_id AS best_match_id,
      wickets AS best_wickets,
      runs_conceded AS best_runs,
      CONCAT(wickets, '/', runs_conceded) AS best_bowling_figures
    FROM second_level_agg
    WHERE rn = 1
    ORDER BY best_wickets DESC, best_runs ASC
  ),
  fourth_level_agg as (
    select bowler,
    COUNT (CASE when wickets = 4 then wickets END) as `4W`,
    COUNT (CASE when wickets >= 5 then wickets END) as `5W`
    from first_level_agg
    group by bowler
  )
SELECT
  ANY_VALUE(p.player_id) AS player_id,
  ANY_VALUE(p.team) AS team,
  b.bowler,
  COUNT(DISTINCT match_id) AS matches,
  COUNT(DISTINCT CONCAT(b.match_id, '-', b.`over`)) AS overs,
  COUNT(ball_id) AS balls_bowled,
  sum(total_runs) AS runs_conceded,
  COUNT(
    CASE
      WHEN
        wicket_kind = 'caught'
        OR wicket_kind = "bowled"
        OR wicket_kind = "lbw"
        OR wicket_kind = "stumped"
        OR wicket_kind = "hit wicket"
        OR wicket_kind = "caught and bowled"
        THEN wicket_kind
      END) AS wickets,
  ROUND(
    SAFE_DIVIDE(
      sum(total_runs), COUNT(DISTINCT CONCAT(b.match_id, '-', b.`over`))),
    2) AS economy,
  ROUND(
    (
      SAFE_DIVIDE(
        sum(total_runs),
        COUNT(
          CASE
            WHEN
              wicket_kind = 'caught'
              OR wicket_kind = "bowled"
              OR wicket_kind = "lbw"
              OR wicket_kind = "stumped"
              OR wicket_kind = "hit wicket"
              OR wicket_kind = "caught and bowled"
              THEN wicket_kind
            END))),
    2) AS average,
  ROUND(
    (
      SAFE_DIVIDE(
        COUNT(ball_id),
        COUNT(
          CASE
            WHEN
              wicket_kind = 'caught'
              OR wicket_kind = "bowled"
              OR wicket_kind = "lbw"
              OR wicket_kind = "stumped"
              OR wicket_kind = "hit wicket"
              OR wicket_kind = "caught and bowled"
              THEN wicket_kind
            END))),
    2) AS strike_rate,
    ANY_VALUE(t.best_bowling_figures) as best_figures,
    ANY_VALUE(f.`4W`) as `4W`,
    ANY_VALUE(f.`5W`) as `5W`
FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball` b
LEFT JOIN `cricket-project-497519.cricket_silver_tables.players` p
  ON b.bowler = p.player_name
LEFT JOIN third_level_agg t on b.bowler = t.bowler
LEFT JOIN fourth_level_agg f on b.bowler = f.bowler
GROUP BY b.bowler
ORDER BY wickets DESC;
