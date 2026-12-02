<?php

test('private compose networks preserve explicit memberships and aliases', function () {
    $declared = ['oauth-private' => ['internal' => true], 'public' => ['internal' => false]];
    expect(composeExplicitPrivateNetworks(['networks' => ['public']], $declared))->toBeNull()
        ->and(composeExplicitPrivateNetworks([
            'x-coolify-private-networks' => true,
            'networks' => ['oauth-private'],
        ], $declared))->toBe(['oauth-private' => null])
        ->and(composeExplicitPrivateNetworks([
            'x-coolify-private-networks' => true,
            'networks' => ['oauth-private' => ['aliases' => ['redis']]],
        ], $declared))->toBe(['oauth-private' => ['aliases' => ['redis']]]);
});

test('private compose networks reject invalid or public declarations', function () {
    $base = ['x-coolify-private-networks' => true, 'networks' => ['private']];
    $declared = ['private' => ['internal' => true], 'public' => ['internal' => false],
        'external' => ['internal' => true, 'external' => true]];
    foreach ([
        ['networks' => []], ['networks' => ['missing']], ['networks' => ['public']],
        ['networks' => ['external']], ['networks' => ['private', 'private']],
        ['ports' => ['6379:6379']], ['network_mode' => 'host'],
        ['x-coolify-private-networks' => false],
    ] as $changes) {
        expect(fn () => composeExplicitPrivateNetworks(array_replace($base, $changes), $declared))
            ->toThrow(InvalidArgumentException::class);
    }
});
