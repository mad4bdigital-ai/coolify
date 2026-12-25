<?php

namespace App\Services;

use App\Models\Application;
use App\Models\Server;
use RuntimeException;

/** Fixed, application-scoped metadata reads through the existing Coolify SSH transport. */
class ApplicationRuntimeDiagnostics
{
    private const FORMAT = <<<'GO'
{"id":{{json .Id}},"name":{{json .Name}},"owner":{{json (index .Config.Labels "coolify.applicationUuid")}},"legacy":{{json (index .Config.Labels "coolify.applicationId")}},"service":{{json (index .Config.Labels "com.docker.compose.service")}},"state":{{json .State.Status}},"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}null{{end}},"restarts":{{json .RestartCount}},"networks":[{{range $n,$v := .NetworkSettings.Networks}}{"name":{{json $n}},"id":{{json $v.NetworkID}},"ip":{{json $v.IPAddress}},"ipv6":{{json $v.GlobalIPv6Address}}},{{end}}null],"enabled":{{json (index .Config.Labels "traefik.enable")}},"selected":{{json (index .Config.Labels "traefik.docker.network")}},"ports":[{{range $k,$v := .Config.Labels}}{{$p := split $k "."}}{{if and (eq (len $p) 7) (eq (index $p 0) "traefik") (eq (index $p 1) "http") (eq (index $p 2) "services") (eq (index $p 4) "loadbalancer") (eq (index $p 5) "server") (eq (index $p 6) "port")}}{{json $v}},{{end}}{{end}}null]}
GO;

    private const PROXY_FORMAT = <<<'GO'
{"state":{{json .State.Status}},"networks":[{{range $n,$v := .NetworkSettings.Networks}}{"name":{{json $n}},"id":{{json $v.NetworkID}}},{{end}}null]}
GO;

    protected function remote(Server $server, string $command): string
    {
        $output = instant_remote_process([$command], $server, true, timeout: 15);
        if (! is_string($output) || strlen($output) > 1048576) {
            throw new RuntimeException('runtime_output_unavailable');
        }

        return $output;
    }

    private function inventory(Server $server, Application $app): array
    {
        $ids = [];
        foreach (['coolify.applicationUuid='.$app->uuid, 'coolify.applicationId='.$app->getKey()] as $label) {
            $out = $this->remote($server, 'docker ps -a --no-trunc --filter '.escapeshellarg('label='.$label)." --format '{{.ID}}'");
            foreach (preg_split('/\R/', $out, -1, PREG_SPLIT_NO_EMPTY) as $id) {
                if (! preg_match('/^[a-f0-9]{64}$/D', $id)) {
                    throw new RuntimeException('invalid_container_id');
                }
                $ids[$id] = true;
                if (count($ids) > 64) {
                    throw new RuntimeException('runtime_inventory_limit');
                }
            }
        }
        $result = array_keys($ids);
        sort($result);

        return $result;
    }

    private function rows(string $output): array
    {
        return array_map(fn ($line) => json_decode($line, true, 32, JSON_THROW_ON_ERROR),
            preg_split('/\R/', $output, -1, PREG_SPLIT_NO_EMPTY));
    }

    private function networks(array $row): array
    {
        $result = [];
        foreach ($row['networks'] as $network) {
            if ($network === null) {
                continue;
            }
            $name = $network['name'];
            $id = $network['id'];
            if (! is_string($name) || ! preg_match('/^[A-Za-z0-9][A-Za-z0-9_.-]{0,254}$/D', $name)
                || ! is_string($id) || ! preg_match('/^[a-f0-9]{64}$/D', $id) || isset($result[$name])) {
                throw new RuntimeException('invalid_network_identity');
            }
            $result[$name] = ['name' => $name, 'network_id' => $id,
                'ipv4' => filter_var($network['ip'] ?? '', FILTER_VALIDATE_IP, FILTER_FLAG_IPV4) ?: null,
                'ipv6' => filter_var($network['ipv6'] ?? '', FILTER_VALIDATE_IP, FILTER_FLAG_IPV6) ?: null];
        }

        return $result;
    }

    private function project(array $row, Application $app): array
    {
        if ($row['owner'] !== $app->uuid && ($row['owner'] !== '' || $row['legacy'] !== (string) $app->getKey())) {
            throw new RuntimeException('container_owner_changed');
        }
        $name = ltrim($row['name'], '/');
        $service = $row['service'];
        $selected = $row['selected'];
        if (! preg_match('/^[A-Za-z0-9][A-Za-z0-9_.-]{0,254}$/D', $name)
            || ! is_string($service) || ! preg_match('/^[A-Za-z0-9_.-]{0,128}$/D', $service)
            || ! is_string($selected) || ! preg_match('/^[A-Za-z0-9_.-]{0,255}$/D', $selected)
            || ! in_array($row['state'], ['created', 'running', 'paused', 'restarting', 'removing', 'exited', 'dead'], true)
            || ! in_array($row['health'], [null, 'none', 'starting', 'healthy', 'unhealthy'], true)
            || ! is_int($row['restarts']) || $row['restarts'] < 0) {
            throw new RuntimeException('invalid_runtime_projection');
        }
        $ports = [];
        foreach ($row['ports'] as $port) {
            if ($port === null) {
                continue;
            }
            if (! is_string($port) || ! preg_match('/^[0-9]{1,5}$/D', $port) || (int) $port < 1 || (int) $port > 65535) {
                throw new RuntimeException('invalid_route_port');
            }
            $ports[] = (int) $port;
        }
        $ports = array_values(array_unique($ports));
        sort($ports);

        return ['container_id' => $row['id'], 'name' => $name, 'compose_service' => $service ?: null,
            'state' => $row['state'], 'health' => $row['health'], 'restart_count' => $row['restarts'],
            'networks' => array_values($this->networks($row)),
            'routing' => ['traefik_enabled' => match ($row['enabled']) {
                'true' => true, 'false' => false, default => null,
            }, 'selected_network' => $selected ?: null, 'backend_ports' => $ports]];
    }

    private function compare(array $container, array $proxy, array $proxyNetworks): array
    {
        $networks = array_column($container['networks'], null, 'name');
        $shared = [];
        foreach ($networks as $name => $network) {
            if (($proxyNetworks[$name]['network_id'] ?? null) === $network['network_id']) {
                $shared[] = $name;
            }
        }
        $selected = $container['routing']['selected_network'];
        $reason = match (true) {
            $container['routing']['traefik_enabled'] !== true => 'TRAEFIK_NOT_EXPLICITLY_ENABLED',
            $proxy['state'] !== 'running' => 'PROXY_NOT_RUNNING',
            $container['state'] !== 'running' => 'CONTAINER_NOT_RUNNING',
            $selected !== null && ! isset($networks[$selected]) => 'SELECTED_NETWORK_NOT_ON_CONTAINER',
            $selected !== null && ! isset($proxyNetworks[$selected]) => 'SELECTED_NETWORK_NOT_ON_PROXY',
            $selected !== null && ! in_array($selected, $shared, true) => 'SELECTED_NETWORK_ID_MISMATCH',
            $shared === [] => 'NO_SHARED_NETWORK',
            $selected === null && count($shared) > 1 => 'NETWORK_SELECTION_AMBIGUOUS',
            $container['routing']['backend_ports'] === [] => 'BACKEND_PORT_NOT_EXPLICIT',
            default => 'NETWORK_MEMBERSHIP_MATCHED',
        };

        return ['container_id' => $container['container_id'], 'reason' => $reason,
            'selected_network' => $selected, 'shared_networks' => $shared];
    }

    public function observe(Application $app, bool $includeProxy = false): array
    {
        $server = $app->destination?->server;
        if (! $server || $server->isSwarm() || ! $server->settings?->is_reachable) {
            throw new RuntimeException('runtime_server_unavailable');
        }
        $ids = $this->inventory($server, $app);
        $containers = [];
        if ($ids !== []) {
            $command = 'docker inspect --type container --format '.escapeshellarg(self::FORMAT).' '.implode(' ', array_map('escapeshellarg', $ids));
            foreach ($this->rows($this->remote($server, $command)) as $row) {
                if (! in_array($row['id'], $ids, true) || isset($containers[$row['id']])) {
                    throw new RuntimeException('runtime_inventory_changed');
                }
                $containers[$row['id']] = $this->project($row, $app);
            }
        }
        if (count($containers) !== count($ids) || $ids !== $this->inventory($server, $app)) {
            throw new RuntimeException('runtime_inventory_changed');
        }
        $data = ['state' => 'OBSERVED', 'application_uuid' => $app->uuid, 'server_uuid' => $server->uuid,
            'containers' => array_values($containers), 'snapshot_atomic' => false,
            'http_connectivity_verified' => false, 'mutation_performed' => false];
        if ($includeProxy) {
            $data['proxy'] = ['state' => 'UNAVAILABLE', 'diagnostics' => []];
            if ($server->proxyType() !== 'TRAEFIK') {
                $data['proxy']['reason'] = 'UNSUPPORTED_PROXY_TYPE';
            } else {
                try {
                    $rows = $this->rows($this->remote($server, 'docker inspect --type container --format '.escapeshellarg(self::PROXY_FORMAT).' coolify-proxy'));
                    if (count($rows) !== 1 || ! in_array($rows[0]['state'], ['created', 'running', 'paused', 'restarting', 'removing', 'exited', 'dead'], true)) {
                        throw new RuntimeException('invalid_proxy_projection');
                    }
                    $networks = $this->networks($rows[0]);
                    $data['proxy'] = ['state' => 'OBSERVED', 'container_state' => $rows[0]['state'],
                        'diagnostics' => array_map(fn ($container) => $this->compare($container, $rows[0], $networks), array_values($containers))];
                } catch (\Throwable) {
                    $data['proxy']['reason'] = 'PROXY_READBACK_UNAVAILABLE';
                }
            }
        }

        return $data;
    }
}
