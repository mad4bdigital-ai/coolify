<?php

use App\Models\Application;
use App\Models\InstanceSettings;
use App\Models\Project;
use App\Models\Server;
use App\Models\StandaloneDocker;
use App\Models\Team;
use App\Models\User;
use App\Services\ApplicationRuntimeDiagnostics;
use Illuminate\Foundation\Testing\RefreshDatabase;

uses(RefreshDatabase::class);

beforeEach(function () {
    config(['cache.default' => 'array', 'session.driver' => 'array', 'queue.default' => 'sync']);
    InstanceSettings::query()->delete();
    $settings = new InstanceSettings(['is_mcp_server_enabled' => true]);
    $settings->id = 0;
    $settings->save();
    $this->team = Team::factory()->create();
    $this->user = User::factory()->create();
    $this->team->members()->attach($this->user->id, ['role' => 'owner']);
    session(['currentTeam' => $this->team]);
    $this->server = Server::factory()->create(['team_id' => $this->team->id]);
    $this->server->settings()->update(['is_reachable' => true, 'is_usable' => true]);
    $this->server->proxy->set('type', 'TRAEFIK');
    $this->server->save();
    $destination = StandaloneDocker::where('server_id', $this->server->id)->firstOrFail();
    $project = Project::factory()->create(['team_id' => $this->team->id]);
    $this->application = Application::factory()->create([
        'environment_id' => $project->environments()->firstOrFail()->id,
        'destination_id' => $destination->id,
        'destination_type' => $destination->getMorphClass(),
    ]);
});

function runtimeMcpCall(string $name, array $args, array $abilities = ['read', 'read:sensitive'])
{
    auth()->forgetGuards();
    $token = test()->user->createToken('runtime-fixture', $abilities)->plainTextToken;

    return test()->withHeaders([
        'Accept' => 'application/json, text/event-stream',
        'Authorization' => 'Bearer '.$token,
    ])->postJson('/mcp', [
        'jsonrpc' => '2.0', 'id' => 1, 'method' => 'tools/call',
        'params' => ['name' => $name, 'arguments' => (object) $args],
    ]);
}

function runtimeFixtureRow(): array
{
    return [
        'id' => str_repeat('a', 64), 'name' => '/fixture-gateway',
        'owner' => test()->application->uuid, 'legacy' => '', 'service' => 'gateway',
        'state' => 'running', 'health' => null, 'restarts' => 1,
        'networks' => [['name' => 'ingress', 'id' => str_repeat('b', 64), 'ip' => '192.0.2.10', 'ipv6' => ''], null],
        'enabled' => 'true', 'selected' => 'ingress', 'ports' => ['8080', null],
        'unexpected' => 'fixture-private-value',
    ];
}

test('runtime diagnostics projects owned inventory and proxy network mismatch', function () {
    $row = runtimeFixtureRow();
    $proxy = ['state' => 'running', 'networks' => [['name' => 'ingress', 'id' => str_repeat('c', 64)], null]];
    $reader = Mockery::mock(ApplicationRuntimeDiagnostics::class)->makePartial()->shouldAllowMockingProtectedMethods();
    $reader->shouldReceive('remote')->times(6)->andReturn($row['id'], '', json_encode($row), $row['id'], '', json_encode($proxy));
    $data = $reader->observe($this->application->fresh(), true);
    expect($data['containers'])->toHaveCount(1)
        ->and($data['containers'][0]['routing']['backend_ports'])->toBe([8080])
        ->and($data['proxy']['diagnostics'][0]['reason'])->toBe('SELECTED_NETWORK_ID_MISMATCH')
        ->and($data['http_connectivity_verified'])->toBeFalse()
        ->and($data['mutation_performed'])->toBeFalse()
        ->and(json_encode($data))->not->toContain('fixture-private-value');
});

test('runtime diagnostics refuses ownership drift', function () {
    $row = runtimeFixtureRow();
    $row['owner'] = 'different-application';
    $row['legacy'] = (string) $this->application->getKey();
    $reader = Mockery::mock(ApplicationRuntimeDiagnostics::class)->makePartial()->shouldAllowMockingProtectedMethods();
    $reader->shouldReceive('remote')->times(3)->andReturn($row['id'], '', json_encode($row));
    expect(fn () => $reader->observe($this->application->fresh()))->toThrow(RuntimeException::class, 'container_owner_changed');
});

test('runtime diagnostics refuses inventory drift', function () {
    $row = runtimeFixtureRow();
    $reader = Mockery::mock(ApplicationRuntimeDiagnostics::class)->makePartial()->shouldAllowMockingProtectedMethods();
    $reader->shouldReceive('remote')->times(5)->andReturn($row['id'], '', json_encode($row), '', '');
    expect(fn () => $reader->observe($this->application->fresh()))->toThrow(RuntimeException::class, 'runtime_inventory_changed');
});

test('runtime diagnostics tools preserve team and sensitive read boundaries', function (string $tool) {
    $reader = Mockery::mock(ApplicationRuntimeDiagnostics::class);
    $reader->shouldNotReceive('observe');
    app()->instance(ApplicationRuntimeDiagnostics::class, $reader);
    $denied = runtimeMcpCall($tool, ['application_uuid' => $this->application->uuid], ['read']);
    $denied->assertOk();
    expect($denied->json('result.isError'))->toBeTrue();

    $other = Team::factory()->create();
    $project = Project::factory()->create(['team_id' => $other->id]);
    $foreign = Application::factory()->create([
        'environment_id' => $project->environments()->firstOrFail()->id,
        'destination_id' => $this->application->destination_id,
        'destination_type' => $this->application->destination_type,
    ]);
    $denied = runtimeMcpCall($tool, ['application_uuid' => $foreign->uuid]);
    $denied->assertOk();
    expect($denied->json('result.isError'))->toBeTrue();
})->with([
    'get_container_inventory', 'get_container_networks', 'get_container_routing',
    'get_container_health', 'get_proxy_diagnostics',
]);

test('runtime diagnostics MCP returns only requested projection', function () {
    $data = ['state' => 'OBSERVED', 'containers' => [[
        'container_id' => str_repeat('a', 64), 'name' => 'gateway', 'compose_service' => 'gateway',
        'state' => 'running', 'health' => null, 'restart_count' => 0,
        'networks' => [['name' => 'ingress']], 'routing' => ['backend_ports' => [8080]],
        'unexpected' => 'fixture-private-value',
    ]]];
    $reader = Mockery::mock(ApplicationRuntimeDiagnostics::class);
    $reader->shouldReceive('observe')->once()->withArgs(fn ($app, $proxy) => $app->uuid === $this->application->uuid && $proxy === false)->andReturn($data);
    app()->instance(ApplicationRuntimeDiagnostics::class, $reader);
    $response = runtimeMcpCall('get_container_health', ['application_uuid' => $this->application->uuid]);
    $response->assertOk();
    $body = json_decode($response->json('result.content.0.text'), true, flags: JSON_THROW_ON_ERROR);
    expect($body['data']['containers'][0]['restart_count'])->toBe(0)
        ->and($body['data']['containers'][0])->not->toHaveKey('routing')
        ->and($body['data']['containers'][0])->not->toHaveKey('networks')
        ->and(json_encode($body))->not->toContain('fixture-private-value');
});
