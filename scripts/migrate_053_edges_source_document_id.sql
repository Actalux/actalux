-- Migration 053: index edges(source_document_id) for graph projection deletes.
--
-- replace_document_graph deletes all edges for a document before re-inserting.
-- Without this index, nightly crawl-minutes jobs filter ~260k rows via sequential
-- scan (Supabase performance advisor). Apply manually in the SQL editor after review.

CREATE INDEX IF NOT EXISTS idx_edges_source_document_id ON edges (source_document_id);