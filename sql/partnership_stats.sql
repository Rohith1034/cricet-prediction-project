CREATE OR REPLACE TABLE `cricket-project-497519.cricket_gold_tables.partnership_stats` AS

WITH standardized_partnerships AS (
  SELECT
    match_id,
    -- Step 1: Alphabetically sort the two batsmen so "A & B" and "B & A" become identical pairs
    CASE WHEN striker < non_striker THEN striker ELSE non_striker END AS batsman_1,
    CASE WHEN striker < non_striker THEN non_striker ELSE striker END AS batsman_2,
    
    -- Step 2: Isolating strictly batter runs (ignoring extras entirely)
    batter_runs AS valid_partnership_runs,
    
    -- Step 3: Pass down ball_id for counting total rows faced
    ball_id
  FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
)

SELECT
  batsman_1,
  batsman_2,
  COUNT(DISTINCT match_id) AS matches,
  SUM(valid_partnership_runs) AS partnership_runs,
  COUNT(ball_id) AS balls,
  
  -- Step 4: Compute their scoring efficiency together (Strike Rate based on raw balls faced)
  ROUND(SAFE_DIVIDE(SUM(valid_partnership_runs), COUNT(ball_id)) * 100, 2) AS partnership_strike_rate
FROM standardized_partnerships
GROUP BY batsman_1, batsman_2;