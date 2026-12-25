<?php

// Run only in a disposable, network-disabled target image with the exact
// candidate parser bind-mounted read-only. No application or DB bootstrap.
require '/var/www/html/vendor/autoload.php';

$src = file_get_contents('/var/www/html/bootstrap/helpers/parsers.php');
if ($src === false || hash('sha256', $src) !== 'eaf94a599ffcf5f79118b92c8bb0caa95a1af82b69050fb8c00126aafae782f2') {
    throw new RuntimeException('candidate identity mismatch');
}
$start = strpos($src, 'function applicationParser(');
$end = $start === false ? false : strpos($src, 'function resolveServicePart(', $start);
if ($start === false || $end === false) {
    throw new RuntimeException('application parser scope missing');
}
$section = substr($src, $start, $end - $start);
$begin = '        if (! $use_network_mode && $privateNetworks === null) {';
$finish = '        /**'."\n".'         * Finds or adds a variable';
$a = strpos($section, $begin);
$b = $a === false ? false : strpos($section, $finish, $a);
if ($a === false || $b === false) {
    throw new RuntimeException('network block missing');
}
$block = substr($section, $a, $b - $a);
if (! str_contains($block, '$networks_temp = collect($privateNetworks ?? []);')) {
    throw new RuntimeException('missing membership block');
}

// The exact digest above binds this evaluation to a reviewed source fragment.
// This is a partial integration fixture, not execution of applicationParser.
$declared = ['oauth-private' => ['internal' => true], 'shell-private' => ['internal' => true], 'default' => []];
$services = [
    'redis' => ['image' => 'redis:7-alpine', 'x-coolify-private-networks' => true, 'networks' => ['oauth-private']],
    'gateway' => ['image' => 'redis:7-alpine', 'networks' => ['default', 'oauth-private', 'shell-private']],
    'backend' => ['image' => 'redis:7-alpine', 'networks' => ['default', 'shell-private']],
];
$expected = [
    'redis' => ['oauth-private'],
    'gateway' => ['default', 'oauth-private', 'shell-private', 'fixture-base', 'fixture-destination'],
    'backend' => ['default', 'shell-private', 'fixture-base', 'fixture-destination'],
];
$topLevel = collect(['networks' => collect($declared)]);
$resource = (object) ['settings' => (object) ['connect_to_docker_network' => true], 'destination' => (object) ['network' => 'fixture-destination']];
$baseNetwork = collect(['fixture-base']);
$isPullRequest = false;
$renamesServices = true;
$pullRequestId = 0;
foreach ($services as $serviceName => &$service) {
    $privateNetworks = composeExplicitPrivateNetworks($service, $declared);
    $networks = collect($service['networks']);
    $ports = collect([]);
    $use_network_mode = false;
    eval($block);
    if ($networks_temp->keys()->all() !== $expected[$serviceName]) {
        throw new RuntimeException('membership mismatch: '.$serviceName);
    }
    $service['networks'] = $networks_temp->all();
    unset($service['x-coolify-private-networks']);
}
unset($service);

echo Symfony\Component\Yaml\Yaml::dump(['services' => $services, 'networks' => $topLevel->get('networks')->all()], 10, 2);
