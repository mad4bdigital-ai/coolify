<?php

use App\Support\ComposeNetworkMigrationPreflight as Preflight;

test('existing proxy attachment blocks a network label migration before stop', function () {
    $id = str_repeat('a', 64);
    $desired = ['name' => 'project_oauth-private', 'internal' => true,
        'labels' => ['com.coolify.proxy.exclude' => 'true']];
    $actual = ['id' => $id, 'name' => $desired['name'], 'internal' => true,
        'attachable' => false, 'driver' => 'bridge', 'endpoints' => 1,
        'labels' => ['com.docker.compose.project' => 'project', 'com.docker.compose.network' => 'oauth-private']];
    expect(Preflight::assess($desired, $actual, $id))->toBe([
        'changed' => ['labels'], 'endpoints' => 1, 'blocked' => true,
    ]);
    expect(Preflight::assess(array_diff_key($desired, ['labels' => true]), $actual, $id)['blocked'])->toBeFalse();
    $actual['endpoints'] = 0;
    expect(Preflight::assess($desired, $actual, $id)['blocked'])->toBeFalse();
    $actual['endpoints'] = 2;
    $actual['labels']['com.coolify.proxy.exclude'] = 'true';
    expect(Preflight::assess($desired, $actual, $id)['blocked'])->toBeFalse();
    expect(fn () => Preflight::assess($desired, $actual, str_repeat('b', 64)))->toThrow(InvalidArgumentException::class);
});

test('network candidate discovery skips external and requires exact inventory identities', function () {
    $id = str_repeat('a', 64);
    $resolved = json_encode(['networks' => [
        'oauth' => ['name' => 'project_oauth', 'internal' => true],
        'ingress' => ['name' => 'coolify', 'external' => true],
    ]], JSON_THROW_ON_ERROR);
    expect(array_keys(Preflight::candidates($resolved)))->toBe(['project_oauth']);
    expect(Preflight::inventory($id.' project_oauth'))->toBe(['project_oauth' => $id]);
    expect(fn () => Preflight::inventory($id." project_oauth\n".$id.' project_oauth'))->toThrow(InvalidArgumentException::class);
});
