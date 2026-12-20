-- Preserve case-sensitive slug identity on existing databases.
-- The same five definitions are used by the inline fresh-install DDL.
ALTER TABLE pinakes_review MODIFY COLUMN slug VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE pinakes_review_rejections MODIFY COLUMN slug VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE pinakes_records MODIFY COLUMN slug VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE pinakes_record_claims MODIFY COLUMN slug VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE pinakes_record_sources MODIFY COLUMN slug VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
