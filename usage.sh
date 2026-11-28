# Prints the work account's rate-limit report as one JSON line.
# Claude Code emits it as a stream-json rate_limit_event after any request;
# a raw API call with the same subscription token is refused, so the probe
# asks the CLI. Runs from /tmp so no project instructions are loaded.
set -eu
token=$(cat "${CLAUDE_TOKEN_DIR:-/run/secrets/claude}/oauth-token")
[ -n "$token" ] || { echo "no work account token" >&2; exit 1; }
cd /tmp
unset ANTHROPIC_API_KEY ANTHROPIC_AUTH_TOKEN ANTHROPIC_BASE_URL
CLAUDE_CODE_OAUTH_TOKEN="$token" timeout 120 claude -p "Reply with exactly: OK" \
  --model haiku --max-turns 1 --output-format stream-json --verbose |
  grep -m1 '"type":"rate_limit_event"'
