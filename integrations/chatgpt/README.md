# NCZ MNEMOS + ChatGPT

ChatGPT has no hook system. The way to make it use memory on its own is
instructions: the connector gives it the tools, and the instructions tell it
when to use them.

## 1. Connect

Run `mnemos remote connect-info chatgpt` for the exact steps against your
server. The long version is in
[docs/connectors/chatgpt-pro-developer-mode.md](../../docs/connectors/chatgpt-pro-developer-mode.md).
In short: turn on Developer Mode, add a custom connector with your server's
`/mcp` URL, and approve the consent page with the OAuth admin passphrase.

## 2. Add the instructions

Paste the text in [custom-instructions.md](custom-instructions.md) into one of
these places:

- **Custom instructions** in ChatGPT's personalization settings, to apply it to every chat.
- A **Project's instructions**, to apply it to one project only. This is the best fit if you keep one project per codebase.
- A **Custom GPT's instructions** field, if you built a GPT on the MNEMOS actions.

## 3. Check it

Ask: "What do you remember about this project?" Then tell it a decision and
start a new chat. If the second chat knows the decision, it is working.

ChatGPT decides for itself when to call a tool, so it will sometimes skip a
search. If that happens, say "check memory first".
