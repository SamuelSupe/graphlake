MATCH (d:Deployment)-[:ReleasedTo]->(s:Service)-[:OwnedBy]->(t:Team)
MATCH (e:ErrorWindow)-[:Affects]->(s)
WHERE d.env = e.env AND d.released_ms >= e.window_start_ms AND d.released_ms <= e.window_end_ms
RETURN s.service AS service, d.env AS env, d.version AS version, t.team AS team, e.error_count AS errors
ORDER BY service, version
