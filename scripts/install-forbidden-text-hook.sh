#!/bin/sh
# Install the pre-commit hook that refuses forbidden text. Run once per clone:
#   sh scripts/install-forbidden-text-hook.sh
# The hook runs scripts/check-forbidden-text.py over what is staged. It reads your own rules from
# .git/info/forbidden-text when that file exists, and otherwise the tracked forbidden-text.txt.
# It also refuses a commit whose author or committer address matches a rule, so the name a project
# keeps out of its files cannot leave through the history instead.
# To add rules that must stay private, create .git/info/forbidden-text — git never commits that path.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
hooks=$(git -C "$root" rev-parse --git-path hooks)
mkdir -p "$hooks"
hook="$hooks/pre-commit"
if [ -e "$hook" ] && ! grep -q "check-forbidden-text" "$hook"; then
  printf 'refusing to overwrite %s: it is not a hook this script installed\n' "$hook" >&2
  exit 1
fi
cat > "$hook" <<'HOOK'
#!/bin/sh
# Installed by scripts/install-forbidden-text-hook.sh — runs check-forbidden-text over staged files.
root=$(git rev-parse --show-toplevel)
exec python3 "$root/scripts/check-forbidden-text.py" "$root" --staged --identity
HOOK
chmod +x "$hook"
if [ ! -e "$(git -C "$root" rev-parse --git-path info/forbidden-text)" ]; then
  printf 'no private rules yet: copy forbidden-text.txt to %s and add your own\n' "$(git -C "$root" rev-parse --git-path info/forbidden-text)"
fi
printf 'installed %s\n' "$hook"
