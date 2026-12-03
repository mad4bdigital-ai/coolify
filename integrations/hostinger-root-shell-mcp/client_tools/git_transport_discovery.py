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
