<?php

namespace App\Mcp\Tools;

use App\Mcp\Concerns\BuildsResponse;
use App\Mcp\Concerns\ResolvesResource;
use App\Mcp\Concerns\ResolvesTeam;
use App\Services\ApplicationRuntimeDiagnostics;
use Illuminate\Contracts\JsonSchema\JsonSchema;
use Laravel\Mcp\Request;
use Laravel\Mcp\Response;
use Laravel\Mcp\Server\Tool;

abstract class ApplicationRuntimeTool extends Tool
{
    use BuildsResponse;
    use ResolvesResource;
    use ResolvesTeam;

    protected string $view = 'inventory';

    public function handle(Request $request): Response
    {
        if ($error = $this->ensureAbility($request, 'read:sensitive', $this->name)) {
            return $error;
        }
        $team = $this->resolveTeamId($request);
        $uuid = $request->get('application_uuid');
        if ($team === null || ! is_string($uuid) || ! preg_match('/^[A-Za-z0-9-]{1,128}$/D', $uuid)) {
            return $this->mcpError($request, 'Valid application_uuid and team token required.');
        }
        $app = $this->resolveTeamResource($team, 'application', $uuid);
        $server = $app?->destination?->server;
        if (! $app || ! $server || (int) $server->team_id !== $team) {
            return $this->mcpError($request, 'Application or destination server not found within team.');
        }
        try {
            $data = app(ApplicationRuntimeDiagnostics::class)->observe($app, $this->view === 'proxy');
            $fields = match ($this->view) {
                'health' => ['container_id', 'name', 'compose_service', 'state', 'health', 'restart_count'],
                'networks' => ['container_id', 'name', 'compose_service', 'networks'],
                'routing' => ['container_id', 'name', 'compose_service', 'routing'],
                'proxy' => ['container_id', 'name', 'compose_service', 'state', 'health', 'networks', 'routing'],
                default => ['container_id', 'name', 'compose_service', 'state', 'health'],
            };
            $data['containers'] = array_map(fn ($row) => array_intersect_key($row, array_flip($fields)), $data['containers']);
        } catch (\Throwable) {
            $data = ['state' => 'UNAVAILABLE', 'reason' => 'runtime_readback_failed_or_inventory_changed',
                'application_uuid' => $uuid, 'server_uuid' => $server->uuid,
                'http_connectivity_verified' => false, 'mutation_performed' => false];
        }

        return $this->mcpSuccess($request, $this->respond($data), ['resource_uuid' => $uuid,
            'outcome' => $data['state'] === 'OBSERVED' ? 'observed' : 'unavailable']);
    }

    public function schema(JsonSchema $schema): array
    {
        return ['application_uuid' => $schema->string()->description('Team-owned application UUID. Actual containers are discovered from its destination.')->required()];
    }
}
