# Brand and naming

The product is named **NCZ MNEMOS**. An unrelated project is also called
mnemos, so the bare name causes confusion; the prefix keeps ours distinct.

## When to use which name

- Use **NCZ MNEMOS** in titles, first mentions, logo alt text, the CLI
  banner, the OAuth consent page, package descriptions and other
  user-facing text.
- After the first mention in a document, **MNEMOS** is fine.
- For repository references use `ncz-os/mnemos`.

## What stays `mnemos`

These are identifiers that clients, scripts and deployments key on. They do
not change with the display name:

- package and import names (`mnemos`, `mnemos-core`), and the `mnemos` command
- environment variable prefixes (`MNEMOS_*`)
- container image and repository names (`ghcr.io/ncz-os/mnemos-enterprise`)
- URLs, file and directory names, API paths
- database, migration and metric names
- MCP tool names and the MCP server name (`serverInfo.name` is `mnemos`)
- git tags and release names
- generated files (regenerate them; do not edit by hand)

Changing any of these breaks existing installs, so a rename needs its own
migration plan and is not part of display branding.
