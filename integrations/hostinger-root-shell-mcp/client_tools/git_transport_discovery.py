"""Observe configured Git routes in operator-controlled local checkouts.

No credential search, identity substitution, config mutation, push, or
authorization inference. An optional read uses existing Git configuration.
"""
import hashlib
import json
import os
import re
import subprocess

_REPO = re.compile(r"[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+")
_REMOTE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_HEAD = re.compile(r"([0-9a-f]{40}|[0-9a-f]{64})\tHEAD\n?")


def _git(repo, *args):
    result = subprocess.run(
        ["git", "-C", os.fspath(repo), *args],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0"},
        timeout=12, check=False, text=True,
    )
    if result.returncode != 0:
        raise ValueError("git_observation_unavailable")
    return result.stdout


def _route(url, repository):
    for scheme, prefix in (
        ("SSH", "git@github.com:"),
        ("SSH", "ssh://git@github.com/"),
        ("HTTPS", "https://github.com/"),
    ):
        if url.startswith(prefix):
            path = url[len(prefix):]
            if path.endswith(".git"):
                path = path[:-4]
            if path.casefold() == repository.casefold():
                return scheme
    return None


def _snapshot(repo, remote, repository):
    routes = {}
    for direction, flags in (("fetch", ()), ("push", ("--push",))):
        urls = _git(repo, "remote", "get-url", "--all", *flags, remote).splitlines()
        if len(urls) != 1 or not _route(urls[0], repository):
            raise ValueError("remote_scope_or_route_ambiguous")
        routes[direction] = (urls[0], _route(urls[0], repository))
    return routes


def observe(repo, remote, repository, *, probe_read=False):
    """Fresh route observation, not reusable authority or a write preflight.

    The checkout and existing Git configuration must be operator controlled.
    The probe is opt-in and never tries a different route after failure.
    """
    if (not isinstance(remote, str) or not _REMOTE.fullmatch(remote)
            or not isinstance(repository, str) or not _REPO.fullmatch(repository)
            or repository.split("/")[1] in (".", "..")
            or type(probe_read) is not bool):
        raise ValueError("invalid_transport_scope")
    result = {"contract": "registry.git-transport-observation.v1",
              "repository": repository, "remote": remote,
              "state": "UNAVAILABLE", "fetch_transport": None,
              "push_transport": None, "read_state": "NOT_PROBED",
              "write_state": "NOT_VERIFIED", "authorization_granted": False,
              "automatic_retry": False, "configuration_mutated": False}
    try:
        routes = _snapshot(repo, remote, repository)
        result.update(state="CONFIGURED", fetch_transport=routes["fetch"][1],
                      push_transport=routes["push"][1])
        result["route_sha256"] = hashlib.sha256(json.dumps(
            [repository.casefold(), remote, routes], sort_keys=True).encode()).hexdigest()
        if probe_read:
            observed = _git(repo, "ls-remote", "--exit-code", remote, "HEAD")
            match = _HEAD.fullmatch(observed)
            if not match or _snapshot(repo, remote, repository) != routes:
                result.update(state="UNCONFIRMED", read_state="UNCONFIRMED")
            else:
                result.update(state="READ_OBSERVED", read_state="VERIFIED",
                              observed_head=match.group(1))
    except (ValueError, OSError, subprocess.SubprocessError, UnicodeError):
        result.update(state="UNCONFIRMED" if probe_read else "UNAVAILABLE",
                      read_state="UNCONFIRMED" if probe_read else "NOT_PROBED")
    return result


def observe_outgoing_deployment_intent(repo, before, candidate, *, purpose="source_only"):
    """Mirror the native all-message skip rule over an exact local push range.

    No push, rewrite, deploy, settings change or CI qualification. Before must
    be the independently observed remote ref; the caller still owns CAS.
    """
    if (not isinstance(before, str) or not re.fullmatch(r"[0-9a-f]{40}", before)
            or not isinstance(candidate, str) or not re.fullmatch(r"[0-9a-f]{40}", candidate)
            or purpose not in ("source_only", "release")):
        raise ValueError("invalid_deployment_intent")
    base = {"contract": "registry.outgoing-deployment-intent.v1",
            "before": before, "candidate": candidate, "purpose": purpose,
            "state": "UNCONFIRMED", "push_performed": False,
            "deployment_authorized": False, "configuration_mutated": False}
    try:
        if before == candidate:
            return {**base, "state": "NO_CHANGE"}
        _git(repo, "merge-base", "--is-ancestor", before, candidate)
        identities = _git(repo, "rev-list", "--max-count=257", before + ".." + candidate).splitlines()
        if not 1 <= len(identities) <= 256 or any(not re.fullmatch(r"[0-9a-f]{40}", sha) for sha in identities):
            return {**base, "reason": "outgoing_range_unconfirmed_or_too_large"}
        # Read messages only, not file contents; do not expose message text.
        raw = _git(repo, "log", "-z", "--format=%H%x00%B", "--max-count=257", before + ".." + candidate)
        fields = raw.split("\x00")
        if fields[-1] != "" or len(fields) != 2 * len(identities) + 1:
            return {**base, "reason": "outgoing_message_inventory_unconfirmed"}
        messages = dict(zip(fields[0:-1:2], fields[1:-1:2]))
        if set(messages) != set(identities) or any(not message.strip() for message in messages.values()):
            return {**base, "reason": "outgoing_message_inventory_unconfirmed"}
        unmarked = sorted(sha for sha, message in messages.items()
                          if "[skip cd]" not in message.lower() and "[skip ci]" not in message.lower())
        ci_suppressed = sorted(sha for sha, message in messages.items()
                               if any(marker in message.lower() for marker in
                                      ("[skip ci]", "[ci skip]", "[no ci]", "[skip actions]", "[actions skip]")))
        native_skip = not unmarked
        compatible = (native_skip and not ci_suppressed if purpose == "source_only"
                      else not native_skip and not ci_suppressed)
        return {**base, "state": "COMPATIBLE" if compatible else "REVIEW_REQUIRED",
                "outgoing_commits": len(identities), "native_skip_expected": native_skip,
                "unmarked_commits": unmarked, "ci_suppression_markers": ci_suppressed,
                "webhook_delivery_verified": False, "ci_verified": False}
    except (OSError, ValueError, subprocess.SubprocessError, UnicodeError):
        return {**base, "reason": "outgoing_range_unavailable"}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Observe exact outgoing native deployment intent without pushing")
    parser.add_argument("repository")
    parser.add_argument("--before", required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--purpose", choices=("source_only", "release"), default="source_only")
    args = parser.parse_args()
    report = observe_outgoing_deployment_intent(args.repository, args.before, args.candidate,
                                               purpose=args.purpose)
    print(json.dumps(report, sort_keys=True))
    raise SystemExit(0 if report["state"] in ("COMPATIBLE", "NO_CHANGE") else 2)
