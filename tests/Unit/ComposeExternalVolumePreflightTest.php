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


test('registry state discovery requires one exact project and logical volume candidate', function () {
    $owned = ['name' => 'preserved-oauth-state', 'project' => 'project-a', 'logical' => 'oauth-state', 'consumers' => []];
    $foreign = ['name' => 'foreign-state', 'project' => 'project-b', 'logical' => 'oauth-state', 'consumers' => []];
    expect(ComposeExternalVolumePreflight::registryStateCandidate([$owned, $foreign], 'project-a'))->toBe('preserved-oauth-state')
        ->and(ComposeExternalVolumePreflight::registryStateCandidate([$foreign], 'project-a'))->toBeNull()
        ->and(ComposeExternalVolumePreflight::registryStateCandidate([$owned, array_replace($owned, ['name' => 'other-state'])], 'project-a'))->toBeNull();
});

test('registry state discovery rejects a foreign consumer and never infers ownership by name', function () {
    $owned = ['name' => 'project-a_oauth-state', 'project' => 'project-a', 'logical' => 'oauth-state', 'consumers' => [
        ['project' => 'project-b', 'service' => 'oauth-redis'],
    ]];
    expect(ComposeExternalVolumePreflight::registryStateCandidate([$owned], 'project-a'))->toBeNull()
        ->and(ComposeExternalVolumePreflight::registryStateCandidate([array_replace($owned, ['project' => null, 'consumers' => []])], 'project-a'))->toBeNull();
});

test('registry state discovery only runs for the reserved unresolved external declaration', function () {
    $config = ['services' => ['app' => []], 'volumes' => ['oauth-state' => ['external' => true, 'name' => 'mad4b-registry-oauth-state-configuration-required']]];
    expect(ComposeExternalVolumePreflight::needsRegistryStateDiscovery(json_encode($config)))->toBeTrue();
    $config['volumes']['oauth-state']['name'] = 'verified-state';
    expect(ComposeExternalVolumePreflight::needsRegistryStateDiscovery(json_encode($config)))->toBeFalse();
});


test('shared discovery distinguishes cache candidates from shared writable storage', function () {
    $config = ['services' => [
        'a' => ['image' => 'fixture:1', 'environment' => ['SECRET' => 'private-fixture'], 'networks' => ['ingress' => []], 'volumes' => [
            ['type' => 'volume', 'source' => 'first', 'target' => '/data'],
        ]],
        'b' => ['image' => 'fixture:1', 'networks' => ['ingress' => []], 'volumes' => [
            ['type' => 'volume', 'source' => 'second', 'target' => '/data', 'read_only' => true],
        ]],
    ], 'networks' => ['ingress' => ['name' => 'shared-ingress', 'external' => true]], 'volumes' => [
        'first' => ['name' => 'same-native-volume'], 'second' => ['name' => 'same-native-volume'],
    ]];
    $plan = ComposeExternalVolumePreflight::sharedResources(json_encode($config));
    expect($plan['image_reuse_candidates'])->toBe(['fixture:1' => ['a', 'b']])
        ->and($plan['external_network_dependencies'])->toBe(['shared-ingress' => ['a', 'b']])
        ->and($plan['shared_volume_dependencies']['same-native-volume'])->toBe([
            'consumers' => 2, 'writers' => 1, 'policy' => 'APPLICATION_COMPATIBILITY_REQUIRED',
        ])->and($plan['authorization_inferred'])->toBeFalse()
        ->and(json_encode($plan))->not->toContain('private-fixture');
    $config['services']['a']['volumes'][0]['read_only'] = true;
    expect(ComposeExternalVolumePreflight::sharedResources(json_encode($config))['shared_volume_dependencies']['same-native-volume']['policy'])->toBe('READ_ONLY_CANDIDATE');
});

test('protected state rejects cross project or concurrent Redis consumers', function () {
    $own = ['project' => 'project-a', 'service' => 'oauth-redis'];
    expect(ComposeExternalVolumePreflight::protectedStateConsumersAreCompatible([], 'project-a'))->toBeTrue()
        ->and(ComposeExternalVolumePreflight::protectedStateConsumersAreCompatible([$own], 'project-a'))->toBeTrue()
        ->and(ComposeExternalVolumePreflight::protectedStateConsumersAreCompatible([$own, $own], 'project-a'))->toBeFalse()
        ->and(ComposeExternalVolumePreflight::protectedStateConsumersAreCompatible([['project' => 'project-b', 'service' => 'oauth-redis']], 'project-a'))->toBeFalse()
        ->and(ComposeExternalVolumePreflight::protectedStateConsumersAreCompatible([['project' => 'project-a', 'service' => 'other']], 'project-a'))->toBeFalse();
});

test('protected state identity requires the normalized Redis data mount', function () {
    $config = ['services' => ['oauth-redis' => ['volumes' => [
        ['type' => 'volume', 'source' => 'oauth-state', 'target' => '/data'],
    ]]], 'volumes' => ['oauth-state' => ['external' => true, 'name' => 'existing-state']]];
    expect(ComposeExternalVolumePreflight::protectedRegistryStateName(json_encode($config)))->toBe('existing-state');
    $config['services']['oauth-redis']['volumes'][0]['target'] = '/tmp';
    expect(ComposeExternalVolumePreflight::protectedRegistryStateName(json_encode($config)))->toBeNull();
});


test('existing anonymous state is selected by the verified same application mount rather than its name', function () {
    $name = str_repeat('a', 64);
    $row = ['project' => 'project-a', 'owner' => 'project-a', 'service' => 'oauth-redis', 'state' => 'running',
        'mounts' => [['name' => $name, 'destination' => '/data', 'type' => 'volume', 'driver' => 'local', 'rw' => true], null]];
    expect(ComposeExternalVolumePreflight::mountedRegistryState([$row], 'project-a'))->toBe($name)
        ->and(ComposeExternalVolumePreflight::mountedRegistryState([], 'project-a'))->toBeNull()
        ->and(ComposeExternalVolumePreflight::mountedRegistryState([$row, $row], 'project-a'))->toBeNull()
        ->and(ComposeExternalVolumePreflight::mountedRegistryState([$row], 'project-b'))->toBeNull()
        ->and(ComposeExternalVolumePreflight::mountedRegistryState([array_replace($row, ['owner' => 'project-b'])], 'project-a'))->toBeNull();
    $row['mounts'][0]['destination'] = '/tmp';
    expect(ComposeExternalVolumePreflight::mountedRegistryState([$row], 'project-a'))->toBeNull();
});

test('generated binding only replaces the unresolved protected state declaration', function () {
    $name = str_repeat('b', 64);
    $config = ['services' => ['oauth-redis' => ['image' => 'redis:7-alpine']], 'volumes' => [
        'oauth-state' => ['external' => true, 'name' => '$' . '{REGISTRY_OAUTH_STATE_VOLUME:-mad4b-registry-oauth-state-configuration-required}'],
        'other' => ['external' => true, 'name' => 'other-state'],
    ]];
    $bound = ComposeExternalVolumePreflight::bindMountedRegistryState($config, $name);
    expect($bound['volumes']['oauth-state']['name'])->toBe($name)
        ->and($bound['volumes']['other'])->toBe($config['volumes']['other'])
        ->and($bound['services'])->toBe($config['services']);
    expect(fn () => ComposeExternalVolumePreflight::bindMountedRegistryState($bound, 'other-state'))->toThrow(InvalidArgumentException::class);
});


test('native registry interlock refuses missing fence, mismatched candidate and unsettled execution', function () {
    $sha = str_repeat('a', 40);
    $report = [
        'contract' => 'registry.deployment-observation.v1',
        'deployment_admission_fence' => ['state' => 'PAUSED', 'candidate_sha' => $sha],
        'direct_execution' => ['state' => 'NO_MARKERS_OBSERVED', 'outstanding_count' => 0],
        'active_jobs_observed' => 0,
        'active_workflow_tasks' => 0,
        'execution_continuity' => ['local_observation_complete' => true, 'remote_settlement_verified' => false],
        'execution_evidence_debt' => ['state' => 'NO_LOCAL_GAPS_OBSERVED'],
        'remote_process_tree_verified' => false,
    ];
    expect(ComposeExternalVolumePreflight::registryDeploymentHoldReason(null, $sha))->toBe('deployment_observation_unavailable')
        ->and(ComposeExternalVolumePreflight::registryDeploymentHoldReason($report, 'HEAD'))->toBe('exact_candidate_required')
        ->and(ComposeExternalVolumePreflight::registryDeploymentHoldReason($report, str_repeat('b', 40)))->toBe('deployment_candidate_mismatch')
        ->and(ComposeExternalVolumePreflight::registryDeploymentHoldReason(array_replace($report, ['deployment_admission_fence' => ['state' => 'OPEN']]), $sha))->toBe('deployment_fence_not_paused')
        ->and(ComposeExternalVolumePreflight::registryDeploymentHoldReason(array_replace($report, ['active_jobs_observed' => 1]), $sha))->toBe('local_execution_unsettled_or_unverified')
        ->and(ComposeExternalVolumePreflight::registryDeploymentHoldReason(array_replace($report, ['execution_evidence_debt' => ['state' => 'UNRESOLVED']]), $sha))->toBe('unresolved_execution_evidence')
        ->and(ComposeExternalVolumePreflight::registryDeploymentHoldReason($report, $sha))->toBe('remote_settlement_unverified');
    $report['execution_continuity']['remote_settlement_verified'] = true;
    $report['remote_process_tree_verified'] = true;
    $report['deployment_authorized'] = true;
    expect(ComposeExternalVolumePreflight::registryDeploymentHoldReason($report, $sha))->toBe('release_interlock_not_qualified');
});

test('native interlock precedes deployment and restart execution for opt-in applications', function () {
    $source = file_get_contents(dirname(__DIR__, 2).'/app/Jobs/ApplicationDeploymentJob.php');
    $handle = strpos($source, 'public function handle(): void');
    $guard = strpos($source, '$this->enforce_registry_deployment_interlock();', $handle);
    $deploy = strpos($source, '$this->decide_what_to_do();', $handle);
    expect($guard)->not->toBeFalse()->and($deploy)->not->toBeFalse()->and($guard)->toBeLessThan($deploy)
        ->and($source)->toContain("->where('key', 'REGISTRY_DEPLOYMENT_DRAIN_REQUIRED')->exists()")
        ->and($source)->toContain("throw new DeploymentException('Registry deployment interlock:");
});
