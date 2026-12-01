## P3 community: A discovery with more replies than the server's row cap shows only the oldest ones
Where: `web/supabase_client.py::get_discovery_responses`
Opened: 2026-12-01

The card reads a discovery's replies in one request, oldest first, with no paging,
so the server's cap on rows per request (Supabase's default is 1000) cuts the list
off. The newest replies are the ones lost, including a reply just posted, since the
list is read again after a post. `count_discovery_responses` already pages against
the server's exact total, so the count on a closed card would disagree with the
list. Nothing reaches this yet: replies had never worked before this fix. Fix
sketch: page the same way the count does, or read a bounded newest set and say how
many are older.
