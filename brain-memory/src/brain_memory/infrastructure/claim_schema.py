"""Additive claim tables: reusable chunk extractions and current document claims.

Explicitly installed, FORCE RLS on every table, checksum-fenced like the other
optional schemas.
"""

from __future__ import annotations

from brain_memory.infrastructure.optional_schema import OptionalSchema

TABLES = (
    "remnexa_claim_schema_v1",
    "remnexa_claim_extraction_v1",
    "remnexa_claim_chunk_v1",
    "remnexa_claim_v1",
    "remnexa_claim_vector_v1",
    "remnexa_claim_vector_outbox_v1",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS remnexa_claim_schema_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 version integer NOT NULL, checksum text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,version)
);
CREATE TABLE IF NOT EXISTS remnexa_claim_extraction_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 input_hash text NOT NULL CHECK(input_hash ~ '^[0-9a-f]{64}$'),
 extractor_version text NOT NULL,
 body jsonb NOT NULL CHECK(octet_length(body::text)<262144),
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant_id,namespace_key,input_hash)
);
CREATE TABLE IF NOT EXISTS remnexa_claim_chunk_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 document_id text NOT NULL CHECK(length(document_id) BETWEEN 1 AND 256),
 chunk_ordinal integer NOT NULL CHECK(chunk_ordinal>=0),
 chunk_start integer NOT NULL CHECK(chunk_start>=0), input_hash text NOT NULL,
 PRIMARY KEY(tenant_id,namespace_key,document_id,chunk_ordinal),
 FOREIGN KEY(tenant_id,namespace_key,input_hash)
  REFERENCES remnexa_claim_extraction_v1(tenant_id,namespace_key,input_hash)
);
CREATE TABLE IF NOT EXISTS remnexa_claim_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 document_id text NOT NULL CHECK(length(document_id) BETWEEN 1 AND 256),
 ordinal integer NOT NULL CHECK(ordinal>=0),
 input_hash text NOT NULL, extractor_version text NOT NULL,
 claim text NOT NULL, spans jsonb NOT NULL,
 attributed boolean NOT NULL, valid_from text, valid_until text,
 PRIMARY KEY(tenant_id,namespace_key,document_id,ordinal),
 FOREIGN KEY(tenant_id,namespace_key,input_hash)
  REFERENCES remnexa_claim_extraction_v1(tenant_id,namespace_key,input_hash)
);
ALTER TABLE remnexa_claim_v1 ADD COLUMN IF NOT EXISTS document_version text
 CHECK(document_version ~ '^[0-9a-f]{64}$');
CREATE INDEX IF NOT EXISTS remnexa_claim_v1_text
 ON remnexa_claim_v1 USING gin(to_tsvector('simple', claim));
CREATE TABLE IF NOT EXISTS remnexa_claim_vector_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 vector_id uuid NOT NULL,
 collection text NOT NULL, document_id text NOT NULL,
 ordinal integer NOT NULL CHECK(ordinal>=0),
 PRIMARY KEY(tenant_id,namespace_key,vector_id)
);
CREATE INDEX IF NOT EXISTS remnexa_claim_vector_v1_doc
 ON remnexa_claim_vector_v1(tenant_id,namespace_key,document_id);
CREATE TABLE IF NOT EXISTS remnexa_claim_vector_outbox_v1 (
 tenant_id text NOT NULL, namespace_key text NOT NULL,
 vector_id uuid NOT NULL, collection text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,namespace_key,collection,vector_id)
);
"""
CLAIM_SCHEMA = OptionalSchema(name="claim", ddl=SCHEMA, tables=TABLES, lock=75681394031)
CHECKSUM = CLAIM_SCHEMA.checksum
install = CLAIM_SCHEMA.install
ready = CLAIM_SCHEMA.ready
