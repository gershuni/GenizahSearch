## [Unreleased] -- Delete your own reply to a discovery (web, branch `fix/discovery-reply-delete`)

### Added
- **The author of a reply to a community discovery can delete it**, signed or anonymous: a
  delete button on their own replies, a confirmation, then the list is drawn again. Nobody
  else sees the button.
- `migrations/create_discovery_responses_table.sql` adds two functions that only signed-in
  users may call and that answer only for the caller: `my_discovery_response_ids` (which
  replies are theirs, since the page cannot see the author of an anonymous reply) and
  `delete_my_discovery_response`. The table still has no DELETE grant.
- `web/supabase_client.py::get_my_discovery_response_ids` and `delete_discovery_response`;
  a delete that changes nothing says so, and a failed one shows the site's own message.

### Deploy
Code first, then run the whole migration file again in the Supabase SQL editor (it is
re-runnable) and its verify queries. Until it is run, no delete button appears.
