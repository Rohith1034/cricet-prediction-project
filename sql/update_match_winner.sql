UPDATE `cricket-project-497519.cricket_silver_tables.matches` m
SET 
  m.winner = src.calculated_winner,
  m.result = src.calculated_result
FROM (
  WITH match_scores AS (
    -- Step 1: Calculate total runs scored by each team in every match
    SELECT 
      match_id,
      batting_team,
      SUM(total_runs) AS total_runs,
      -- Track the maximum innings number to figure out who batted first vs second
      MAX(innings) as innings_num
    FROM `cricket-project-497519.cricket_silver_tables.ball_by_ball`
    GROUP BY match_id, batting_team
  ),
  
  match_comparison AS (
    -- Step 2: Pivot the teams into Team A and Team B to compare scores side by side
    SELECT 
      match_id,
      MAX(CASE WHEN innings_num = 1 THEN batting_team END) AS team_1,
      MAX(CASE WHEN innings_num = 1 THEN total_runs END) AS score_1,
      MAX(CASE WHEN innings_num = 2 THEN batting_team END) AS team_2,
      MAX(CASE WHEN innings_num = 2 THEN total_runs END) AS score_2
    FROM match_scores
    GROUP BY match_id
  )
  
  -- Step 3: Determine the winner based on the higher score
  SELECT 
    match_id,
    CASE 
      WHEN score_1 > score_2 THEN team_1
      WHEN score_2 > score_1 THEN team_2
      ELSE 'Tie/No Result'
    END AS calculated_winner,
    CASE 
      WHEN score_1 > score_2 THEN CONCAT('Won by ', (score_1 - score_2), ' runs')
      WHEN score_2 > score_1 THEN 'Won by chasing team'
      ELSE 'Tie'
    END AS calculated_result
  FROM match_comparison
) src
WHERE m.match_id = src.match_id;