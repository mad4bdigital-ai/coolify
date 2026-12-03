<?php

use App\Models\Application;
use App\Models\Environment;
use App\Models\InstanceSettings;
use App\Models\PrivateKey;
use App\Models\Project;
use App\Models\Server;
use App\Models\StandaloneDocker;
use App\Models\Team;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Process;
use Illuminate\Support\Facades\Queue;
use Symfony\Component\Yaml\Yaml;

uses(RefreshDatabase::class);

beforeEach(function () {
    Server::flushIdentityMap();
    InstanceSettings::unguarded(fn () => InstanceSettings::firstOrCreate(['id' => 0]));
    config(['constants.ssh.mux_enabled' => false]);
    Bus::fake();
    Queue::fake();
    Process::fake(['*' => Process::result(output: '')]);

    $team = Team::factory()->create();
    $key = PrivateKey::factory()->create(['team_id' => $team->id]);
    $server = Server::factory()->create([
        'team_id' => $team->id,
        'private_key_id' => $key->id,
    ]);
    $this->destination = StandaloneDocker::where('server_id', $server->id)->firstOrFail();
    $project = Project::factory()->create(['team_id' => $team->id]);
    $this->environment = $project->environments()->first()
        ?? Environment::factory()->create(['project_id' => $project->id]);
});

function registryFixtureApplication(array $compose, ?array $domains = null): Application
{
    $application = Application::factory()->create([
        'build_pack' => 'dockercompose',
        'docker_compose_raw' => Yaml::dump($compose, 10, 2),
        'docker_compose_domains' => $domains === null ? null : json_encode($domains, JSON_THROW_ON_ERROR),
        'environment_id' => test()->environment->id,
        'destination_id' => test()->destination->id,
        'destination_type' => test()->destination->getMorphClass(),
    ]);
    $application->update(['compose_parsing_version' => '5']);
    $application->settings()->update(['connect_to_docker_network' => true]);

    return $application->fresh();
}

function registryFixtureCompose(): array
{
    return [
        'services' => [
            'redis' => [
                'image' => 'redis:7-alpine',
                'x-coolify-private-networks' => true,
                'networks' => ['oauth-private' => ['aliases' => ['redis']]],
                'volumes' => ['oauth-state:/data'],
            ],
            'gateway' => [
                'image' => 'nginx:alpine',
                'networks' => ['default', 'oauth-private', 'shell-private'],
            ],
            'backend' => [
                'image' => 'nginx:alpine',
                'networks' => ['default', 'shell-private'],
            ],
        ],
        'networks' => [
            'default' => [],
            'oauth-private' => ['internal' => true],
            'shell-private' => ['internal' => true],
        ],
        'volumes' => [
            'oauth-state' => ['external' => true, 'name' => 'fixture-oauth-state'],
        ],
    ];
}

function registryFixtureNetworkNames(array $service): array
{
    $networks = $service['networks'] ?? [];
    $names = array_is_list($networks) ? $networks : array_keys($networks);
    sort($names);

    return $names;
}

test('registry private network topology survives the full application parser and persistence', function () {
    $original = registryFixtureCompose();
    $application = registryFixtureApplication($original);
    $result = applicationParser($application);
    expect($result->isNotEmpty())->toBeTrue();

    $application->refresh();
    $rendered = Yaml::parse($application->docker_compose);
    $services = $rendered['services'];
    $ordinary = [$application->uuid, $this->destination->network, 'default', 'shell-private'];
    $gateway = [...$ordinary, 'oauth-private'];
    sort($ordinary);
    sort($gateway);

    expect(registryFixtureNetworkNames($services['redis']))->toBe(['oauth-private'])
        ->and(registryFixtureNetworkNames($services['gateway']))->toBe($gateway)
        ->and(registryFixtureNetworkNames($services['backend']))->toBe($ordinary)
        ->and($services['redis']['networks']['oauth-private']['aliases'])->toBe(['redis'])
        ->and($services['redis'])->not->toHaveKey('x-coolify-private-networks')
        ->and($rendered['networks']['oauth-private']['internal'])->toBeTrue()
        ->and($rendered['volumes']['oauth-state'])->toBe($original['volumes']['oauth-state'])
        ->and($services['redis']['volumes'])->toContain('oauth-state:/data')
        ->and(Yaml::parse($application->docker_compose_raw))->toBe($original);
});

test('registry private service rejects published ports, host mode and external networks', function (array $changes, bool $external) {
    $compose = registryFixtureCompose();
    $compose['services']['redis'] = array_replace($compose['services']['redis'], $changes);
    if ($external) {
        $compose['networks']['oauth-private']['external'] = true;
    }
    $application = registryFixtureApplication($compose);

    expect(fn () => applicationParser($application))->toThrow(InvalidArgumentException::class);
})->with([
    'published port' => [['ports' => ['6379:6379']], false],
    'host mode' => [['network_mode' => 'host'], false],
    'external network' => [[], true],
]);

test('registry private service rejects public domains in application settings', function () {
    $application = registryFixtureApplication(registryFixtureCompose(), [
        'redis' => ['domain' => 'https://redis.example.invalid'],
    ]);

    expect(fn () => applicationParser($application))->toThrow(InvalidArgumentException::class);
});
