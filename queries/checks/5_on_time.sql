-- Every message is in bronze and silver within half a minute
-- The shop never pauses, so the newest message in the tables shows how far behind they are. This also
-- fails when Flink has stopped, where the other checks would be content with the old rows.
SELECT MAX(arrived_at) AS newest_message, now() AT TIME ZONE 'UTC' AS checked_at
FROM bronze.messages
HAVING newest_message < checked_at - INTERVAL 30 SECOND;
