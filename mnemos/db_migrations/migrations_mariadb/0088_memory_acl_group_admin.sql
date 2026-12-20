-- Delegated ACL administration for MariaDB, matching the multiuser ACL design.
ALTER TABLE user_groups
  ADD COLUMN is_admin TINYINT(1) NOT NULL DEFAULT 0;
