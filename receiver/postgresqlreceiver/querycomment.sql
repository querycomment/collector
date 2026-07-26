-- Copyright QueryComment Authors
-- SPDX-License-Identifier: Apache-2.0

-- Run this file in every database monitored with explain plans enabled.
-- The current role becomes the function owner and must have only the object
-- privileges needed to explain the monitored workload.

BEGIN;

CREATE OR REPLACE FUNCTION querycomment.explain_statement(l_query text)
RETURNS json
LANGUAGE plpgsql
RETURNS NULL ON NULL INPUT
SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $function$
DECLARE
  plan json;
BEGIN
  SET TRANSACTION READ ONLY;
  EXECUTE pg_catalog.concat('EXPLAIN (FORMAT JSON) ', l_query) INTO plan;
  RETURN plan;
END;
$function$;

REVOKE ALL ON FUNCTION querycomment.explain_statement(text) FROM PUBLIC;

COMMIT;
