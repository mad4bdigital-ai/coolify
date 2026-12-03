<?php

use App\Support\ComposeExternalVolumePreflight;

test('preflight extracts unique resolved external names only', function () {
    $config = json_encode(['services' => ['app' => ['environment' => ['SECRET' => 'fixture-private-value']]], 'volumes' => [
        'oauth-state' => ['external' => true, 'name' => 'existing-state'],
        'alias' => ['external' => true, 'name' => 'existing-state'],
        'managed' => ['name' => 'project-managed'],
    ]]);

    expect(ComposeExternalVolumePreflight::names($config))->toBe(['existing-state']);
});

test('preflight handles applications without external volumes', function () {
    expect(ComposeExternalVolumePreflight::names('{"services":{"web":{}}}'))->toBe([]);
});

test('preflight rejects reserved fallback even if such a volume exists', function () {
    $config = json_encode(['services' => ['app' => []], 'volumes' => [
        'oauth-state' => ['external' => true, 'name' => 'mad4b-registry-oauth-state-configuration-required'],
    ]]);
    expect(fn () => ComposeExternalVolumePreflight::names($config))->toThrow(InvalidArgumentException::class);
});

test('preflight rejects unresolved or malformed external names', function () {
    foreach (['', '$STATE', '../state', 'a;bad', null] as $name) {
        $config = json_encode(['services' => ['app' => []], 'volumes' => ['state' => ['external' => true, 'name' => $name]]]);
        expect(fn () => ComposeExternalVolumePreflight::names($config))->toThrow(InvalidArgumentException::class);
    }
    expect(fn () => ComposeExternalVolumePreflight::names(null))->toThrow(InvalidArgumentException::class);
    expect(fn () => ComposeExternalVolumePreflight::names('invalid'))->toThrow(JsonException::class);
});

test('deployment preflight runs before pulling or stopping the active application', function () {
    $source = file_get_contents(dirname(__DIR__, 2).'/app/Jobs/ApplicationDeploymentJob.php');
    $start = strpos($source, '$this->validate_external_compose_volumes_before_stop();');
    $pull = strpos($source, '$this->pull_docker_compose_images();', $start);
    $stop = strpos($source, '$this->stop_running_container(force: true);', $pull);
    expect($start)->not->toBeFalse()->and($pull)->not->toBeFalse()->and($stop)->not->toBeFalse()
        ->and($start)->toBeLessThan($pull)->and($pull)->toBeLessThan($stop);
});
