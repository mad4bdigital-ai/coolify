<?php

namespace App\Services;

use App\Models\Application;
use App\Models\Server;
use RuntimeException;

/**
 * Opt-in ingress acceptance. Reuses owned container diagnostics and the
 * deployment server transport; never changes routes or restarts a shared proxy.
 */
class ProxyRouteAcceptance
{
    public const LABEL = 'com.mad4b.ingress.health-path';

    public function __construct(private ApplicationRuntimeDiagnostics $diagnostics) {}

    /** Select one explicitly opted-in service and one configured HTTPS origin. */
    public static function contract(array $compose, array $domains): ?array
    {
        $candidates = [];
        foreach ($compose['services'] ?? [] as $service => $definition) {
            $labels = $definition['labels'] ?? [];
            if (! is_array($labels)) {
                continue;
            }
            foreach ($labels as $key => $value) {
                $label = is_string($key) ? $key : explode('=', (string) $value, 2)[0];
                if ($label !== self::LABEL) {
                    continue;
                }
                $path = is_string($key) ? $value : (explode('=', (string) $value, 2)[1] ?? null);
                if ($path !== '/healthz' || ! is_string($service)) {
                    throw new RuntimeException('INVALID_INGRESS_CONTRACT');
                }
                $candidates[] = $service;
            }
        }
        if ($candidates === []) {
            return null;
        }
        if (count($candidates) !== 1) {
            throw new RuntimeException('AMBIGUOUS_INGRESS_CONTRACT');
        }
        $service = $candidates[0];
        $url = $domains[$service]['domain'] ?? null;
        if (! is_string($url) || ! preg_match('~\Ahttps://([a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?)/?\z~D', $url, $match)
            || ! str_contains($match[1], '.') || str_contains($match[1], '..')
            || filter_var($match[1], FILTER_VALIDATE_IP)) {
            throw new RuntimeException('HTTPS_ORIGIN_NOT_UNAMBIGUOUS');
        }

        return ['service' => $service, 'host' => $match[1], 'path' => '/healthz'];
    }

    /** Derive the exact live destination, rejecting ambiguous replicas or ports. */
    public static function endpoint(array $observation, string $service): array
    {
        $rows = array_values(array_filter($observation['containers'] ?? [], fn ($row) =>
            $row['compose_service'] === $service && $row['state'] === 'running'));
        if (count($rows) !== 1) {
            throw new RuntimeException('GATEWAY_IDENTITY_NOT_UNAMBIGUOUS');
        }
        $row = $rows[0];
        $match = array_values(array_filter($observation['proxy']['diagnostics'] ?? [], fn ($item) =>
            $item['container_id'] === $row['container_id']));
        $routing = $row['routing'];
        $networks = array_column($row['networks'], null, 'name');
        $selected = $routing['selected_network'];
        $ports = $routing['backend_ports'];
        $ip = $networks[$selected]['ipv4'] ?? null;
        if (count($match) !== 1 || $match[0]['reason'] !== 'NETWORK_MEMBERSHIP_MATCHED'
            || ! is_string($selected) || count($ports) !== 1
            || ! is_int($ports[0]) || $ports[0] < 1 || $ports[0] > 65535
            || ! is_string($ip) || ! filter_var($ip, FILTER_VALIDATE_IP, FILTER_FLAG_IPV4)) {
            throw new RuntimeException('GATEWAY_ROUTE_NOT_UNAMBIGUOUS');
        }

        return ['id' => $row['container_id'], 'ip' => $ip, 'port' => $ports[0],
            'network_id' => $networks[$selected]['network_id']];
    }

    public static function classify(array $samples): string
    {
        if ($samples === [] || count($samples) > 2) {
            return 'UNVERIFIED';
        }
        if (end($samples) === ['direct' => 200, 'route' => 200]) {
            return 'ROUTE_ACCEPTED';
        }
        if (count($samples) === 2 && count(array_filter($samples, fn ($s) =>
            $s['direct'] === 200 && in_array($s['route'], [502, 503, 504], true))) === 2) {
            return 'PROXY_ROUTE_DRIFT_SUSPECTED';
        }
        if (count(array_filter($samples, fn ($s) => $s['direct'] !== 200)) > 0) {
            return 'BACKEND_OR_PROBE_UNAVAILABLE';
        }

        return 'ROUTE_UNVERIFIED';
    }

    protected function remote(Server $server, string $command): string
    {
        $result = instant_remote_process([$command], $server, true, timeout: 15);
        if (! is_string($result) || strlen($result) > 128) {
            throw new RuntimeException('PROBE_UNAVAILABLE');
        }

        return trim($result);
    }

    private function proxyPid(Server $server): string
    {
        $pid = $this->remote($server, "docker inspect --type container --format '{{.State.Pid}}' coolify-proxy");
        if (! preg_match('/\A[1-9][0-9]{0,9}\z/D', $pid)) {
            throw new RuntimeException('PROXY_IDENTITY_UNAVAILABLE');
        }

        return $pid;
    }

    private function status(Server $server, string $pid, array $args): int
    {
        $command = 'nsenter -t '.escapeshellarg($pid).' -n curl --noproxy '.escapeshellarg('*')
            .' --silent --output /dev/null --write-out '.escapeshellarg('%{http_code}')
            .' --max-time 4 --proto '.escapeshellarg('=http,https').' '
            .implode(' ', array_map('escapeshellarg', $args));
        try {
            $status = $this->remote($server, $command);

            return preg_match('/\A[1-5][0-9]{2}\z/D', $status) ? (int) $status : 0;
        } catch (\Throwable) {
            return 0;
        }
    }

    public function observe(Application $app, array $contract): array
    {
        $server = $app->destination?->server;
        if (! $server || $server->isSwarm() || $server->proxyType() !== 'TRAEFIK') {
            throw new RuntimeException('UNSUPPORTED_PROXY_CONTEXT');
        }
        $endpoint = self::endpoint($this->diagnostics->observe($app, true), $contract['service']);
        $pid = $this->proxyPid($server);
        $host = $contract['host'];
        $path = $contract['path'];
        $samples = [];
        for ($i = 0; $i < 2; $i++) {
            $direct = $this->status($server, $pid, ['--header', 'Host: '.$host,
                'http://'.$endpoint['ip'].':'.$endpoint['port'].$path]);
            $route = $this->status($server, $pid, ['--resolve', $host.':443:127.0.0.1',
                'https://'.$host.$path]);
            $samples[] = ['direct' => $direct, 'route' => $route];
            if ($direct === 200 && $route === 200) {
                break;
            }
            if ($i === 0) {
                sleep(2);
            }
        }
        if ($pid !== $this->proxyPid($server)
            || $endpoint !== self::endpoint($this->diagnostics->observe($app, true), $contract['service'])) {
            throw new RuntimeException('RUNTIME_IDENTITY_CHANGED');
        }

        return ['contract' => 'proxy.route-acceptance.v1', 'state' => self::classify($samples),
            'samples' => $samples, 'public_dns_verified' => false,
            'authenticated_session_verified' => false, 'mutation_performed' => false];
    }
}
