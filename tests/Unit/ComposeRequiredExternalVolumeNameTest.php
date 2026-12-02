<?php

test('external volume names accept required nonempty Compose variables', function () {
    expect(isComposeVolumeNameWithVariables('${REGISTRY_OAUTH_STATE_VOLUME:?Protected OAuth state volume required}'))->toBeTrue()
        ->and(isComposeVolumeNameWithVariables('${STATE:?missing}'))->toBeTrue()
        ->and(isComposeVolumeNameWithVariables('${STATE:-existing-volume}'))->toBeTrue()
        ->and(isComposeVolumeNameWithVariables('$STATE'))->toBeTrue();
    validateComposeExternalVolume('oauth-state', [
        'external' => true,
        'name' => '${REGISTRY_OAUTH_STATE_VOLUME:?Protected OAuth state volume required}',
    ]);
});

test('required external volume names still reject unsafe operands', function () {
    foreach (['${STATE:?$(id)}', '${STATE:?missing; command}', '${STATE:?../path}', '${STATE:?`id`}', '${STATE:?}' . '/'] as $name) {
        expect(isComposeVolumeNameWithVariables($name))->toBeFalse();
    }
    expect(isComposeVolumeNameWithVariables("\$STATE\n"))->toBeFalse();
});
