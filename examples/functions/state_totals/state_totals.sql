-- One row per state with at least $minimum registered voters.
WITH totals AS (
  SELECT state, sum(voters) AS voters, sum(registered) AS registered
  FROM counties GROUP BY state
)
SELECT state, voters, registered,
       share(CAST(voters AS DOUBLE), CAST(registered AS DOUBLE)) AS turnout
FROM totals WHERE registered >= $minimum
ORDER BY state
