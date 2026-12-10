## [Unreleased] -- The retired custom GPT's documents leave the repository (web, branch `claude/retire-gpt-docs`)

OpenAI retired custom GPTs on 2026-12-11; the MCP server (`integrations/mcp/`, `POST /mcp`)
replaces the GenizahSearch GPT for ChatGPT, Claude and Gemini. Its setup guide, instructions,
acceptance prompts and `validate.py` (which checked the instructions' length for the GPT editor) are
removed from `integrations/chatgpt/`. What the website still serves stays: the `/api/chatgpt`
facade the MCP server calls, its schema (`openapi.json`, built by `build_schema.py`), the privacy
page at `/ai/privacy` and `/api/chatgpt/privacy`, and `smoke_test.py`. The schema and the facade's
responses are checked by `tests/test_chatgpt_api.py`, `tests/test_chatgpt_details.py`,
`tests/test_chatgpt_jobs.py`, `tests/test_chatgpt_pagination.py` and
`tests/test_native_matching_api.py`. Nothing changes what the website, the desktop, the API or MCP
offer.
