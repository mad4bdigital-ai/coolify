#!/usr/bin/env python3
"""Build an exact-version MCP diagnostics candidate in a disposable checkout.

Does not deploy, contact any server, read credentials, or replace the target's
catalog or access implementation. Fail closed on a different compatibility
baseline or an existing candidate.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

TARGET = "f55221789d0f39a1157de2e4728b5538cb916d33"
BASELINES = {
    "app/Mcp/Servers/CoolifyServer.php": "e434911f53f4720a48e8c6af6c9f278219c21617",
    "app/Mcp/Concerns/ChecksTokenAbilities.php": "a46d4250243996a51a1c865f6998d9cb1766be21",
    "app/Mcp/Concerns/ResolvesTeam.php": "784b39835e3c5c21bfbb4bb1bc6466c72d98839b",
    "app/Mcp/Concerns/ResolvesResource.php": "eb002234a8ce0c66184a61efbf41094637a7c899",
    "app/Mcp/Concerns/BuildsResponse.php": "6cde90dc07751d7868e940d12cefbc774cee96b4",
    "app/Services/Access/AccessResolver.php": "7fa160cf56a0956a66ce385b534ae53bcd7ddcce",
}
TOOLS = (
    "GetContainerInventory", "GetContainerNetworks", "GetContainerRouting",
    "GetContainerHealth", "GetProxyDiagnostics",
)
BASE = "app/Mcp/Tools/ApplicationRuntimeTool.php"
SERVER = "app/Mcp/Servers/CoolifyServer.php"
TEST = "tests/Feature/Mcp/ContainerRuntimeDiagnosticsTest.php"
NEW = ["app/Services/ApplicationRuntimeDiagnostics.php", BASE,
       *("app/Mcp/Tools/" + name + ".php" for name in TOOLS), TEST]


def replace_once(value, old, new):
    if value.count(old) != 1:
        raise ValueError("compatibility_anchor_mismatch")
    return value.replace(old, new, 1)


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def blob(value):
    return hashlib.sha1(b"blob " + str(len(value)).encode() + b"\0" + value).hexdigest()


def prepare(source, target):
    source, target = Path(source).resolve(), Path(target).resolve()
    if source == target or git(target, "rev-parse", "HEAD") != TARGET:
        raise ValueError("unexpected_compatibility_target")
    for name, expected in BASELINES.items():
        path = target / name
        if path.is_symlink() or blob(path.read_bytes()) != expected:
            raise ValueError("baseline_changed:" + name)
    for name in NEW:
        if (target / name).exists() or (target / name).is_symlink():
            raise ValueError("candidate_already_present:" + name)

    changes = {name: (source / name).read_text() for name in NEW}
    base = changes[BASE]
    base = replace_once(base, "use App\\Mcp\\Concerns\\BuildsResponse;",
                        "use App\\Mcp\\Concerns\\BuildsResponse;\n"
                        "use App\\Mcp\\Concerns\\ChecksTokenAbilities;\n"
                        "use App\\Services\\Access\\AccessResolver;")
    base = replace_once(base, "    use BuildsResponse;", "    use BuildsResponse;\n    use ChecksTokenAbilities;")
    base = replace_once(base, "    public function handle(Request $request): Response",
                        """    public function shouldRegister(): bool
    {
        return $this->currentTokenCan('read:sensitive');
    }

    public function handle(Request $request): Response""")
    base = replace_once(base, "        $app = $this->resolveTeamResource($team, 'application', $uuid);",
                        """        // Server-level runtime metadata follows the target's existing
        // whole-team visibility policy, including direct invocation.
        if (! $this->canReadSensitiveData($request)
            || ! app(AccessResolver::class)->coversWholeTeam($request->user(), $team)) {
            return $this->mcpError($request, 'Runtime diagnostics require whole-team sensitive read access.');
        }
        $app = $this->resolveTeamResource($team, 'application', $uuid);""")
    changes[BASE] = base
    for name in TOOLS:
        path = "app/Mcp/Tools/" + name + ".php"
        changes[path] = replace_once(changes[path], "class " + name + " extends",
                                     "use Laravel\\Mcp\\Server\\Tools\\Annotations\\IsReadOnly;\n\n"
                                     "#[IsReadOnly]\nclass " + name + " extends")
    server = (target / SERVER).read_text()
    server = replace_once(server, "use App\\Mcp\\Tools\\GetLogs;\n",
                          "use App\\Mcp\\Tools\\GetLogs;\n" +
                          "".join("use App\\Mcp\\Tools\\" + name + ";\n" for name in TOOLS))
    server = replace_once(server, "        GetLogs::class,\n",
                          "        GetLogs::class,\n" +
                          "".join("        " + name + "::class,\n" for name in TOOLS))
    server = replace_once(server, "    public const TEAM_LEVEL_TOOLS = [\n",
                          "    public const TEAM_LEVEL_TOOLS = [\n" +
                          "".join("        " + name + "::class,\n" for name in TOOLS))
    changes[SERVER] = server

    # Reuse the native branch tests; target-specific discovery denies a
    # non-sensitive caller before dispatch rather than returning isError.
    test = changes[TEST]
    test = replace_once(test,
                        "    $denied->assertOk();\n    expect($denied->json('result.isError'))->toBeTrue();\n\n    $other",
                        "    $denied->assertStatus(400);\n    expect($denied->json('error.message'))->toBe('Tool ['.$tool.'] not found.');\n\n    $other")
    test += r"""

test('compatibility diagnostics appear only in the sensitive read catalog', function () {
    $names = ['get_container_inventory', 'get_container_networks', 'get_container_routing',
        'get_container_health', 'get_proxy_diagnostics'];
    foreach ([['read'], ['read', 'read:sensitive']] as $abilities) {
        auth()->forgetGuards();
        $token = $this->user->createToken('runtime-catalog-fixture', $abilities)->plainTextToken;
        $response = $this->withHeaders([
            'Accept' => 'application/json, text/event-stream',
            'Authorization' => 'Bearer '.$token,
        ])->postJson('/mcp', [
            'jsonrpc' => '2.0', 'id' => 1, 'method' => 'tools/list',
            'params' => (object) [],
        ]);
        $response->assertOk();
        $tools = collect($response->json('result.tools'))->keyBy('name');
        foreach ($names as $name) {
            expect($tools->has($name))->toBe(count($abilities) === 2);
            if (count($abilities) === 2) {
                expect($tools[$name]['annotations']['readOnlyHint'])->toBeTrue();
            }
        }
        expect($tools->has('get_application'))->toBeTrue();
    }
});
"""
    changes[TEST] = test

    for name, value in changes.items():
        path = target / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value, encoding="utf-8")
    return {"contract": "registry.runtime-diagnostics-compatibility.v1",
            "target_commit": TARGET, "source_commit": git(source, "rev-parse", "HEAD"),
            "files": {name: hashlib.sha256(value.encode()).hexdigest()
                      for name, value in sorted(changes.items())},
            "deployment_performed": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--target", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(args.source, args.target), sort_keys=True))
