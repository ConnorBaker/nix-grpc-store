#!/usr/bin/env bash
# Report how the branches merged into an integration build compare with
# INTEGRATION.md and with their current tips. See INTEGRATION.md. No network
# access: fetch the fork (remote `fork`) and upstream (remote `origin`) first
# to compare against their current state.
#
# Usage: maintainers/integration-status.sh [<integration commit>]   (default: HEAD)
#
# Reads the INTEGRATION.md committed in <integration commit>, not the work
# tree's. Exits 0 when
#   - the base named in INTEGRATION.md is on the first-parent history and in
#     refs/remotes/origin/main;
#   - every commit above the base on the first-parent history is a merge
#     listed below, an "integration: describe the merged branches" commit
#     that changes only INTEGRATION.md and maintainers/integration-status.sh,
#     or a commit whose subject INTEGRATION.md lists under "## Reverts"
#     ("- `<subject>`: ...");
#   - the merges above the base, oldest first, are exactly what
#     INTEGRATION.md lists, in order, each merge's second parent being the
#     head listed for it: the merged-branches table's rows ("Merge branch
#     '<branch>' into integration"), with each "Upstream `main` at `<sha>` is
#     merged ... after merge <n>" ("Merge upstream main") and each "`<branch>`
#     is merged a second time after merge <n>, at the head row <r> names. ...
#     Its first merge (<r>) took `<sha>`" placed after row <n>; sentences
#     naming the same <n> are placed in the order of their lines in the file;
#   - every upstream `main` merged here is in refs/remotes/origin/main;
#   - every row's refs/remotes/fork/<branch> exists and is at the head that
#     row names (a local refs/heads/<branch> elsewhere is only reported);
# 1 otherwise, and 2 when <integration commit> or its INTEGRATION.md cannot
# be read. A failing git command that a check depends on never yields 0:
# it is reported as a mismatch (1) where it reads as one, otherwise the
# script stops with git's status. Lookups that only print (the local-branch
# note, the summary header) can fail without changing the exit status.
# Row and merge numbers are decimal without leading zeros.

set -euo pipefail

rev=${1:-HEAD}
head=$(git rev-parse --verify --quiet "$rev^{commit}") || {
    echo "integration-status: '$rev' is not a commit" >&2
    exit 2
}
manifest=$(git show "$head:INTEGRATION.md" 2>/dev/null) || {
    echo "integration-status: $rev has no INTEGRATION.md" >&2
    exit 2
}

problems=0
upstream_name="upstream main"
describe_subject="integration: describe the merged branches"
upstream=$(git rev-parse --verify --quiet "refs/remotes/origin/main^{commit}") || upstream=

# number <text>: true when <text> is a decimal number without a leading zero.
number() {
    [[ $1 =~ ^[1-9][0-9]*$ ]]
}

# shellcheck disable=SC2016 # the backticks are literal
base=$(sed -n 's/^Base `main` commit: `\([0-9a-f]\{40\}\)`$/\1/p' <<<"$manifest")
if [[ -z $base ]]; then
    echo "integration-status: INTEGRATION.md names no base commit" >&2
    exit 2
fi
if [[ -z $upstream ]]; then
    echo "MISSING: origin/main does not exist"
    problems=1
elif ! git merge-base --is-ancestor "$base" "$upstream" 2>/dev/null; then
    echo "MISMATCH: base $base is not in origin/main $upstream"
    problems=1
fi

# The subjects INTEGRATION.md lists under "## Reverts".
declare -A reverts=()
section=
while IFS= read -r line; do
    if [[ $line == '## '* ]]; then
        section=${line#'## '}
    elif [[ $section == Reverts && $line =~ ^-\ \`([^\`]+)\`:\  ]]; then
        reverts[${BASH_REMATCH[1]}]=1
    fi
done <<<"$manifest"

# The merges, oldest first, from the first-parent history above the base.
# A failing rev-list ends the loop before the base, which on_chain reports.
declare -a merged_branches=() merged_shas=()
on_chain=false
while read -r commit _ parent2 rest; do
    if [[ $commit == "$base" ]]; then
        on_chain=true
        break
    fi
    subject=$(git log -1 --format=%s "$commit")
    if [[ -n $parent2 ]]; then
        if [[ -n $rest ]]; then
            echo "MISMATCH: $commit is an octopus merge"
            problems=1
        elif [[ $subject =~ ^Merge\ branch\ \'([^\']+)\'\ into\ integration$ ]]; then
            merged_branches=("${BASH_REMATCH[1]}" "${merged_branches[@]}")
            merged_shas=("$parent2" "${merged_shas[@]}")
        elif [[ $subject =~ ^Merge\ upstream\ main(\ [0-9a-f]{7,40})?$ ]]; then
            merged_branches=("$upstream_name" "${merged_branches[@]}")
            merged_shas=("$parent2" "${merged_shas[@]}")
        else
            echo "MISMATCH: merge $commit has an unexpected subject: $subject"
            problems=1
        fi
    elif [[ -n ${reverts[$subject]-} ]]; then
        :
    elif [[ $subject != "$describe_subject" ]]; then
        echo "MISMATCH: $commit is not a merge, \"$describe_subject\" or a listed revert: $subject"
        problems=1
    else
        # Captured first, so that set -e stops the script if git fails.
        paths=$(git diff-tree --no-commit-id --name-only -r "$commit")
        while IFS= read -r path; do
            case $path in
            '' | INTEGRATION.md | maintainers/integration-status.sh) ;;
            *)
                echo "MISMATCH: \"$describe_subject\" $commit changes $path"
                problems=1
                ;;
            esac
        done <<<"$paths"
    fi
done < <(git rev-list --first-parent --parents "$head")
if ! $on_chain; then
    echo "MISMATCH: base $base is not on the first-parent history of $rev"
    problems=1
fi

# The rows of the merged-branches table ("| <n> | `branch` | `sha` | ...").
declare -a row_branches=() row_shas=()
section=
while IFS= read -r line; do
    if [[ $line == '## '* ]]; then
        section=${line#'## '}
        continue
    fi
    [[ $section == "Merged branches" && $line == '| '* ]] || continue
    IFS='|' read -r _ c1 c2 c3 _ <<<"$line"
    c1=${c1//[[:space:]\`]/}
    c2=${c2//[[:space:]\`]/}
    c3=${c3//[[:space:]\`]/}
    [[ $c1 =~ ^[0-9]+$ ]] || continue
    if ! number "$c1" || ((10#$c1 != ${#row_branches[@]} + 1)); then
        echo "MISMATCH: row $c1 ($c2) is not numbered in order"
        problems=1
    fi
    row_branches+=("$c2")
    row_shas+=("$c3")
done <<<"$manifest"
n_rows=${#row_branches[@]}

# Merges INTEGRATION.md places between rows: after row <n>, <branch> at <sha>.
declare -a extra_after=() extra_branches=() extra_shas=()
# What row <r> names is the later merge of a branch merged twice; the merge
# in row <r>'s place took the first merge's head.
declare -A first_head=()
while IFS= read -r line; do
    if [[ $line =~ ^Upstream\ \`main\`\ at\ \`([0-9a-f]{7,40})\`\ is\ merged\ [^.]*after\ merge\ ([0-9]+) ]]; then
        extra_after+=("${BASH_REMATCH[2]}")
        extra_branches+=("$upstream_name")
        extra_shas+=("${BASH_REMATCH[1]}")
    elif [[ $line =~ ^\`([^\`]+)\`\ is\ merged\ a\ second\ time\ after\ merge\ ([0-9]+),\ at\ the\ head\ row\ ([0-9]+)\ names ]]; then
        branch=${BASH_REMATCH[1]}
        after=${BASH_REMATCH[2]}
        r=${BASH_REMATCH[3]}
        if ! number "$r" || ((10#$r > n_rows)) || [[ ${row_branches[10#$r - 1]} != "$branch" ]]; then
            echo "MISMATCH: \`$branch\` is merged a second time at the head of row $r, which is not its row"
            problems=1
            continue
        fi
        if [[ ! $line =~ Its\ first\ merge\ \($r\)\ took\ \`([0-9a-f]{7,40})\` ]]; then
            echo "MISMATCH: \`$branch\` is merged a second time, but INTEGRATION.md names no head for its first merge ($r)"
            problems=1
            continue
        fi
        first_head[$r]=${BASH_REMATCH[1]}
        extra_after+=("$after")
        extra_branches+=("$branch")
        extra_shas+=("${row_shas[r - 1]}")
    fi
done <<<"$manifest"
for i in "${!extra_after[@]}"; do
    if ! number "${extra_after[i]}" || ((10#${extra_after[i]} > n_rows)); then
        echo "MISMATCH: ${extra_branches[i]} at ${extra_shas[i]} is merged after merge ${extra_after[i]}, which is not a row"
        problems=1
    fi
done

# What INTEGRATION.md says was merged, oldest first.
declare -a listed_branches=() listed_shas=()
for ((r = 1; r <= n_rows; r++)); do
    listed_branches+=("${row_branches[r - 1]}")
    listed_shas+=("${first_head[$r]-${row_shas[r - 1]}}")
    for i in "${!extra_after[@]}"; do
        if [[ ${extra_after[i]} == "$r" ]]; then
            listed_branches+=("${extra_branches[i]}")
            listed_shas+=("${extra_shas[i]}")
        fi
    done
done

if ((${#listed_branches[@]} != ${#merged_branches[@]})); then
    echo "MISMATCH: INTEGRATION.md lists ${#listed_branches[@]} merges ($n_rows rows, the rest between them), the history has ${#merged_branches[@]}"
    problems=1
fi
count=${#listed_branches[@]}
((${#merged_branches[@]} > count)) && count=${#merged_branches[@]}
for ((i = 0; i < count; i++)); do
    lb=${listed_branches[i]-(nothing)}
    ls=${listed_shas[i]-(nothing)}
    mb=${merged_branches[i]-(nothing)}
    ms=${merged_shas[i]-(nothing)}
    if [[ $lb != "$mb" || $ms != "$ls"* || -z $ls ]]; then
        echo "MISMATCH: merge $((i + 1)) is $mb at $ms, INTEGRATION.md says $lb at $ls"
        problems=1
    fi
done

# status <merged sha> <tip>: UP-TO-DATE, BEHIND (the tip has newer commits)
# or REWRITTEN (the tip does not contain the merged sha).
status() {
    if [[ $2 == "$1" ]]; then
        echo "UP-TO-DATE"
    elif git merge-base --is-ancestor "$1" "$2"; then
        echo "BEHIND ($(git rev-list --count "$1..$2") commits)"
    else
        echo "REWRITTEN"
    fi
}

echo
echo "Integration $(git rev-parse --short "$head"), base $(git rev-parse --short "$base")"
echo
for i in "${!merged_branches[@]}"; do
    branch=${merged_branches[i]}
    sha=${merged_shas[i]}
    echo "$((i + 1)). $branch merged at $sha"
    if [[ $branch == "$upstream_name" && -n $upstream ]] &&
        ! git merge-base --is-ancestor "$sha" "$upstream"; then
        echo "    MISMATCH: not in origin/main $upstream"
        problems=1
    fi
done

echo
echo "Branch tips (fork; a local branch elsewhere is only noted)"
for r in "${!row_branches[@]}"; do
    branch=${row_branches[r]}
    sha=$(git rev-parse --verify --quiet "${row_shas[r]}^{commit}") || {
        echo "$((r + 1)). $branch: MISMATCH: ${row_shas[r]} is not a commit here"
        problems=1
        continue
    }
    echo "$((r + 1)). $branch at $sha"
    if tip=$(git rev-parse --verify --quiet "refs/remotes/fork/$branch^{commit}"); then
        st=$(status "$sha" "$tip")
        [[ $st == UP-TO-DATE ]] || problems=1
        printf '    %-45s %s  %s\n' "fork/$branch" "$tip" "$st"
    else
        echo "    MISSING: fork/$branch does not exist"
        problems=1
    fi
    if tip=$(git rev-parse --verify --quiet "refs/heads/$branch^{commit}") && [[ $tip != "$sha" ]]; then
        printf '    note: %-39s %s  %s\n' "$branch" "$tip" "$(status "$sha" "$tip")"
    fi
done

exit "$problems"
