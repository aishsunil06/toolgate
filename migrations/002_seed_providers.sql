-- Seed the provider and tool registry.
--
-- Rate limits are the real published ones where a real limit exists:
-- GitHub allows 60 requests an hour unauthenticated, which is 0.0167 per
-- second. The fake provider's limit is set per experiment by the bench.

INSERT INTO providers (name, base_url, rate_limit_per_sec, burst, auth_type, auth_header_name)
VALUES
    ('github',      'https://api.github.com',             0.0167, 10,   'bearer', NULL),
    ('hackernews',  'https://hacker-news.firebaseio.com', 20,     40,   'none',   NULL),
    ('fake',        'http://localhost:9099',              1000,   1000, 'none',   NULL);

INSERT INTO tools
    (provider_id, name, http_method, path_template, args_schema,
     is_idempotent, cache_ttl_seconds, timeout_ms, max_attempts)
VALUES
    ((SELECT id FROM providers WHERE name = 'github'),
     'github.get_repo', 'GET', '/repos/{owner}/{repo}',
     '{"type":"object","required":["owner","repo"],
       "properties":{"owner":{"type":"string"},"repo":{"type":"string"}},
       "additionalProperties":false}'::jsonb,
     true, 300, 10000, 5),

    ((SELECT id FROM providers WHERE name = 'github'),
     'github.list_issues', 'GET', '/repos/{owner}/{repo}/issues',
     '{"type":"object","required":["owner","repo"],
       "properties":{"owner":{"type":"string"},"repo":{"type":"string"}},
       "additionalProperties":false}'::jsonb,
     true, 60, 10000, 5),

    ((SELECT id FROM providers WHERE name = 'hackernews'),
     'hn.get_item', 'GET', '/v0/item/{id}.json',
     '{"type":"object","required":["id"],
       "properties":{"id":{"type":"integer","minimum":1}},
       "additionalProperties":false}'::jsonb,
     true, 300, 10000, 5),

    ((SELECT id FROM providers WHERE name = 'hackernews'),
     'hn.top_stories', 'GET', '/v0/topstories.json',
     '{"type":"object","properties":{},"additionalProperties":false}'::jsonb,
     true, 60, 10000, 5),

    -- Not idempotent and not cached: this is the tool the idempotency
    -- experiment uses, because it is the only one with a side effect.
    ((SELECT id FROM providers WHERE name = 'fake'),
     'fake.side_effect', 'POST', '/sideeffect',
     '{"type":"object","required":["op_id"],
       "properties":{"op_id":{"type":"string"}},
       "additionalProperties":false}'::jsonb,
     false, NULL, 5000, 5),

    ((SELECT id FROM providers WHERE name = 'fake'),
     'fake.echo', 'GET', '/echo',
     '{"type":"object","properties":{"key":{"type":"string"},
       "size_bytes":{"type":"integer"}},"additionalProperties":false}'::jsonb,
     true, 30, 5000, 5),

    -- Same upstream, caching disabled, so the cache experiment can measure
    -- the with/without pair against identical work.
    ((SELECT id FROM providers WHERE name = 'fake'),
     'fake.echo_uncached', 'GET', '/echo',
     '{"type":"object","properties":{"key":{"type":"string"},
       "size_bytes":{"type":"integer"}},"additionalProperties":false}'::jsonb,
     false, NULL, 5000, 5);
