<?php

use App\Services\ProxyRouteAcceptance;

test('ingress acceptance is opt in and bound to one assigned https origin', function () {
    $compose = ['services' => ['gateway' => ['labels' => ['com.mad4b.ingress.health-path=/healthz']]]];
    $domains = ['gateway' => ['domain' => 'https://registry.example.invalid']];
    expect(ProxyRouteAcceptance::contract([], []))->toBeNull()
        ->and(ProxyRouteAcceptance::contract($compose, $domains))->toBe([
            'service' => 'gateway', 'host' => 'registry.example.invalid', 'path' => '/healthz',
        ]);
    expect(fn () => ProxyRouteAcceptance::contract($compose, ['gateway' => ['domain' => 'https://registry.example.invalid:8443']]))->toThrow(RuntimeException::class);
    expect(fn () => ProxyRouteAcceptance::contract($compose, []))->toThrow(RuntimeException::class);
    $compose['services']['other'] = $compose['services']['gateway'];
    expect(fn () => ProxyRouteAcceptance::contract($compose, $domains))->toThrow(RuntimeException::class);
});

test('route drift requires two paired observations and never infers it from backend failure', function () {
    expect(ProxyRouteAcceptance::classify([['direct' => 200, 'route' => 502]]))->toBe('ROUTE_UNVERIFIED')
        ->and(ProxyRouteAcceptance::classify([['direct' => 200, 'route' => 502], ['direct' => 200, 'route' => 503]]))->toBe('PROXY_ROUTE_DRIFT_SUSPECTED')
        ->and(ProxyRouteAcceptance::classify([['direct' => 0, 'route' => 502], ['direct' => 0, 'route' => 502]]))->toBe('BACKEND_OR_PROBE_UNAVAILABLE')
        ->and(ProxyRouteAcceptance::classify([['direct' => 200, 'route' => 502], ['direct' => 200, 'route' => 200]]))->toBe('ROUTE_ACCEPTED')
        ->and(ProxyRouteAcceptance::classify([['direct' => 200, 'route' => 0], ['direct' => 200, 'route' => 0]]))->toBe('ROUTE_UNVERIFIED');
});

test('ingress endpoint requires one owned running gateway with one explicit matched route', function () {
    $row = ['container_id' => str_repeat('a', 64), 'compose_service' => 'gateway', 'state' => 'running',
        'routing' => ['selected_network' => 'ingress', 'backend_ports' => [8080]],
        'networks' => [['name' => 'ingress', 'network_id' => str_repeat('b', 64), 'ipv4' => '192.0.2.10']]];
    $snapshot = ['containers' => [$row], 'proxy' => ['diagnostics' => [
        ['container_id' => $row['container_id'], 'reason' => 'NETWORK_MEMBERSHIP_MATCHED'],
    ]]];
    expect(ProxyRouteAcceptance::endpoint($snapshot, 'gateway')['port'])->toBe(8080);
    $snapshot['containers'][] = $row;
    expect(fn () => ProxyRouteAcceptance::endpoint($snapshot, 'gateway'))->toThrow(RuntimeException::class);
    array_pop($snapshot['containers']);
    $snapshot['proxy']['diagnostics'][0]['reason'] = 'SELECTED_NETWORK_ID_MISMATCH';
    expect(fn () => ProxyRouteAcceptance::endpoint($snapshot, 'gateway'))->toThrow(RuntimeException::class);
});
