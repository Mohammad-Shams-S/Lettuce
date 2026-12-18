-- Target identity is the name (id defaults to uuid5(name) unless pinned in
-- the YAML); URL is a mutable attribute -- a URL edit keeps the same id and
-- history. Drop UNIQUE(url): it would otherwise block a rename (new id,
-- same URL as the stale row) and two targets watching one URL with different
-- regex/interval should be allowed.
ALTER TABLE targets DROP CONSTRAINT targets_url_key;