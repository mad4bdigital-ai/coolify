<?php

use Symfony\Component\Process\Process;

test('standalone proxy skips only explicitly excluded internal networks and unavailable inspections', function () {
    $dir = sys_get_temp_dir().'/proxy-network-policy-'.bin2hex(random_bytes(12));
    mkdir($dir, 0700);
    $script = <<<'BASH'
#!/bin/bash
case "$1:$2" in
    ps:-a) printf 'fixture\n' ;;
    inspect:fixture) printf 'ordinary\ninternal-legacy\nprivate-opt-in\npublic-labelled\nunavailable\nbridge\n' ;;
    network:inspect)
        case "$5" in
            ordinary) printf 'false \n' ;;
            internal-legacy) printf 'true \n' ;;
            private-opt-in) printf 'true true\n' ;;
            public-labelled) printf 'false true\n' ;;
            unavailable) exit 1 ;;
            *) exit 1 ;;
        esac ;;
    network:connect) printf '%s\n' "$3" >> "$FIXTURE_LOG" ;;
    *) exit 1 ;;
esac
BASH;
    try {
        file_put_contents($dir.'/docker', $script);
        chmod($dir.'/docker', 0700);
        $process = new Process(['bash', '-c', proxyStandaloneNetworkConnectCommands()->implode("\n")], null, [
            'PATH' => $dir.':'.getenv('PATH'),
            'FIXTURE_LOG' => $dir.'/connected',
        ]);
        $process->mustRun();
        expect(file($dir.'/connected', FILE_IGNORE_NEW_LINES))->toBe(['internal-legacy', 'ordinary', 'public-labelled']);
    } finally {
        @unlink($dir.'/connected');
        @unlink($dir.'/docker');
        rmdir($dir);
    }
});
