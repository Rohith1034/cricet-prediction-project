UPDATE `cricket-project-497519.cricket_silver_tables.players` p
SET p.player_role = src.calculated_role
FROM (
  WITH raw_player_totals AS (
    -- Step 1: Calculate raw career totals for every single player directly from the source data
    SELECT 
      b.striker AS player_name,
      SUM(b.batter_runs) AS career_runs,
      0 AS career_balls_bowled
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball` b
    GROUP BY b.striker

    UNION DISTINCT

    SELECT 
      b.bowler AS player_name,
      0 AS career_runs,
      COUNT(b.ball_id) AS career_balls_bowled
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball` b
    GROUP BY b.bowler
  ),
  
  player_career_summary AS (
    -- Step 2: Combine the batting and bowling records cleanly to handle pure specialists
    SELECT 
      player_name,
      SUM(career_runs) AS total_runs,
      SUM(career_balls_bowled) AS total_balls_bowled
    FROM raw_player_totals
    GROUP BY player_name
  )

  -- Step 3: Classify into simplified standard roles with no "Emerging" tags
  SELECT 
    player_name,
    CASE 
      -- All-Rounder (Balanced contribution)
      WHEN total_runs > 150 AND total_balls_bowled > 150 THEN 'All-Rounder'
      
      -- Bowling All-Rounder (Heavy bowling focus, but scores minor runs)
      WHEN total_balls_bowled > 200 AND total_runs BETWEEN 50 AND 150 THEN 'Bowling All-Rounder'
      
      -- Pure Bowler (Rarely or never bats, heavy bowling workload)
      WHEN total_balls_bowled > 36 AND total_runs < 50 THEN 'Bowler'
      
      -- Pure Batsman (Default for everyone else, including top-order or low-sample size players)
      ELSE 'Batsman'
    END AS calculated_role
  FROM player_career_summary
) src
WHERE p.player_name = src.player_name;