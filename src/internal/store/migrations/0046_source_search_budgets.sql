-- +goose Up
CREATE TABLE source_search_budgets (
    source_id INTEGER PRIMARY KEY,
    day TEXT NOT NULL,
    searches INTEGER NOT NULL,
    failures INTEGER NOT NULL DEFAULT 0,
    next_allowed INTEGER NOT NULL DEFAULT 0
);

-- +goose Down
DROP TABLE source_search_budgets;
