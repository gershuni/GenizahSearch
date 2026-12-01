## [Unreleased] -- Replies to discoveries (web, branch `fix/discovery-replies`)

Replies under a community discovery work again once
`migrations/create_discovery_responses_table.sql` is run in the Supabase SQL editor
(no tracked file had ever created the table, and production has none). An anonymous
reply hides its author from the database API too, not only on the page.

- The reply box appears under the replies for a signed-in visitor. It had been placed
  where it showed only when drawing the replies failed.
- Until the table exists, a discovery shows no replies section rather than "No
  responses yet".
- A closed discovery card shows how many replies it has (the count was read from a
  column no table has).
- A reply that cannot be posted shows the site's own message instead of the
  database's error text.

Deploy: code at any time; then run the migration (its verify queries are at its end).
