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

/**
 * Project the declared ingress topology into synthetic parser records.
 * No deployment environment values, mounts, commands or credentials are copied.
 */
function registryDeclaredIngressFixture(): array
{
    $source = Yaml::parseFile(getenv('REGISTRY_INGRESS_COMPOSE') ?: base_path('integrations/hostinger-root-shell-mcp/compose.yaml'));
    $services = $source['services'] ?? [];
    $gateways = array_filter($services, fn (array $service) => isset(
        $service['environment']['PROXY_BASE_URL'],
        $service['environment']['UPSTREAM_MCP_URL'],
    ));
    if (count($gateways) !== 1) {
        throw new RuntimeException('Ingress contract missing or ambiguous');
    }
    $gateway = array_key_first($gateways);
    $upstream = parse_url($services[$gateway]['environment']['UPSTREAM_MCP_URL']);
    $backend = $upstream['host'] ?? null;
    $ports = function (array $service): array {
        $result = [];
        foreach ($service['expose'] ?? [] as $expose) {
            if (preg_match('/^([1-9][0-9]{0,4})(?:\/tcp)?$/D', (string) $expose, $matches)
                && (int) $matches[1] <= 65535) {
                $result[] = (int) $matches[1];
            }
        }

        return array_values(array_unique($result));
    };
    $gatewayPorts = $ports($services[$gateway]);
    if (count($gatewayPorts) !== 1 || ! isset($services[$backend])
        || $backend === $gateway || ! in_array($upstream['port'] ?? null, $ports($services[$backend]), true)) {
        throw new RuntimeException('Ingress or upstream port missing or ambiguous');
    }
    $compose = ['services' => [], 'networks' => $source['networks'] ?? []];
    $protected = [];
    $explicitNetwork = null;
    foreach ($services as $name => $service) {
        $projection = array_intersect_key($service, array_flip([
            'image', 'expose', 'ports', 'networks', 'network_mode', 'x-coolify-private-networks',
        ]));
        $projection['image'] ??= 'nginx:alpine';
        if ($name === $gateway) {
            $projection['environment'] = ['UPSTREAM_MCP_URL' => $service['environment']['UPSTREAM_MCP_URL']];
            foreach ($service['labels'] ?? [] as $key => $value) {
                $label = is_string($key) ? $key.'='.$value : $value;
                if (is_string($label) && str_starts_with($label, 'traefik.docker.network=')) {
                    if ($explicitNetwork !== null) {
                        throw new RuntimeException('Multiple ingress network labels');
                    }
                    $explicitNetwork = substr($label, strlen('traefik.docker.network='));
                    $projection['labels'] = [$label];
                }
            }
        }
        $compose['services'][$name] = $projection;
        if (($service['x-coolify-private-networks'] ?? false) === true) {
            $protected[$name] = registryFixtureNetworkNames($service);
        }
        if (in_array('default', registryFixtureNetworkNames($service), true)) {
            $compose['networks']['default'] ??= [];
        }
    }
    if ($protected === [] || isset($protected[$gateway]) || isset($protected[$backend])) {
        throw new RuntimeException('Private state service contract missing');
    }
    if ($explicitNetwork !== null) {
        $memberships = registryFixtureNetworkNames($compose['services'][$gateway]);
        $matching = array_filter($memberships, fn ($key) => ($compose['networks'][$key]['name'] ?? $key) === $explicitNetwork);
        if (count($matching) !== 1) {
            throw new RuntimeException('Ingress network label must resolve to a declared membership');
        }
    }

    return [$compose, $gateway, $gatewayPorts[0], $protected, $explicitNetwork];
}

test('registry declared ingress dynamically resolves the port and isolates non-routed services', function (bool $exactLabels) {
    $server = $this->destination->server;
    $server->proxy->set('type', 'TRAEFIK');
    $server->save();
    $server->settings()->update(['generate_exact_labels' => $exactLabels]);
    Server::flushIdentityMap();

    [$compose, $gateway, $port, $protected, $explicitNetwork] = registryDeclaredIngressFixture();
    $host = 'registry.example.invalid';
    $application = registryFixtureApplication($compose, [
        $gateway => ['domain' => 'https://'.$host],
    ]);
    $application->update(['ports_exposes' => (string) ($port === 80 ? 81 : 80)]);
    applicationParser($application->fresh());
    $rendered = Yaml::parse($application->fresh()->docker_compose);
    $services = $rendered['services'];
    expect(array_keys($services))->toEqualCanonicalizing(array_keys($compose['services']));

    $labels = collect($services[$gateway]['labels'] ?? []);
    $routePorts = $labels->filter(fn ($label) => is_string($label)
        && preg_match('/^traefik\.http\.services\..+\.loadbalancer\.server\.port=/', $label))
        ->map(fn ($label) => substr($label, strrpos($label, '=') + 1))
        ->unique()->values()->all();
    $networkLabels = $labels->filter(fn ($label) => is_string($label)
        && str_starts_with($label, 'traefik.docker.network='))->values()->all();

    expect($labels->contains('traefik.enable=true'))->toBeTrue()
        ->and($networkLabels)->toBe(['traefik.docker.network='.($explicitNetwork ?? $application->uuid)])
        ->and($labels->contains(fn ($label) => is_string($label) && str_contains($label, 'Host('.chr(96).$host.chr(96).')')))->toBeTrue()
        ->and($routePorts)->toBe([(string) $port])
        ->and(registryFixtureNetworkNames($services[$gateway]))->toContain($application->uuid);

    $protectedNetworks = array_values(array_unique(array_merge(...array_values($protected))));
    foreach ($compose['services'] as $name => $service) {
        $declaredNetworks = registryFixtureNetworkNames($service);
        $actual = registryFixtureNetworkNames($services[$name]);
        foreach ($declaredNetworks as $network) {
            expect($actual)->toContain($network);
        }
        if (isset($protected[$name])) {
            expect($actual)->toBe($protected[$name])
                ->and($services[$name])->not->toHaveKey('x-coolify-private-networks');
            foreach ($protected[$name] as $network) {
                expect($rendered['networks'][$network]['internal'])->toBeTrue();
            }
        }
        foreach (array_diff($protectedNetworks, $declaredNetworks) as $network) {
            expect($actual)->not->toContain($network);
        }
        if ($name !== $gateway) {
            $privateLabels = collect($services[$name]['labels'] ?? []);
            expect($privateLabels->contains(fn ($label) => is_string($label) && str_starts_with($label, 'traefik.http.routers.')))->toBeFalse()
                ->and($privateLabels->contains('traefik.enable=true'))->toBeFalse()
                ->and($services[$name]['ports'] ?? [])->toBeEmpty();
        }
    }
})->with([
    'exact Traefik labels' => [true],
    'combined proxy labels' => [false],
]);

test('registry gateway keeps explicit shared ingress selection with or without destination auto attachment', function (bool $autoAttach) {
    $server = $this->destination->server;
    $server->proxy->set('type', 'TRAEFIK');
    $server->save();
    Server::flushIdentityMap();

    $network = $this->destination->network;
    $compose = registryFixtureCompose();
    $compose['networks'][$network] = ['external' => true, 'name' => $network];
    $compose['services']['gateway']['networks'][] = $network;
    $compose['services']['gateway']['labels'] = ['traefik.docker.network='.$network];
    $compose['services']['gateway']['expose'] = ['8080'];
    $application = registryFixtureApplication($compose, [
        'gateway' => ['domain' => 'https://registry.example.invalid'],
    ]);
    $application->settings()->update(['connect_to_docker_network' => $autoAttach]);
    applicationParser($application->fresh());

    $rendered = Yaml::parse($application->fresh()->docker_compose);
    $services = $rendered['services'];
    $labels = collect($services['gateway']['labels']);
    $networkLabels = $labels->filter(fn ($label) => is_string($label)
        && str_starts_with($label, 'traefik.docker.network='))->values()->all();
    expect($networkLabels)->toBe(['traefik.docker.network='.$network])
        ->and(registryFixtureNetworkNames($services['gateway']))->toContain($network)
        ->and($rendered['networks'][$network]['name'])->toBe($network)
        ->and($rendered['networks'][$network]['external'])->toBeTrue()
        ->and($labels->contains(fn ($label) => is_string($label)
            && str_contains($label, '.loadbalancer.server.port=8080')))->toBeTrue()
        ->and(registryFixtureNetworkNames($services['redis']))->toBe(['oauth-private']);

    if (! $autoAttach) {
        expect(registryFixtureNetworkNames($services['backend']))->not->toContain($network);
    }
    foreach (['redis', 'backend'] as $private) {
        expect(collect($services[$private]['labels'] ?? [])->contains('traefik.enable=true'))->toBeFalse()
            ->and($services[$private]['ports'] ?? [])->toBeEmpty();
    }
})->with([
    'automatic destination attachment enabled' => [true],
    'automatic destination attachment disabled' => [false],
]);
