<?php

namespace App\Support;

final class ComposeExternalVolumePreflight
{
    /**
     * Read only normalized Compose JSON. Never expose the document or values
     * from unrelated services in an exception or deployment log.
     *
     * @return list<string>
     */
    public static function names(?string $resolved): array
    {
        if ($resolved === null || $resolved === '') {
            throw new \InvalidArgumentException('Missing normalized Compose configuration.');
        }
        $config = json_decode($resolved, true, flags: JSON_THROW_ON_ERROR);
        if (! is_array($config) || ! isset($config['services']) || ! is_array($config['services'])) {
            throw new \InvalidArgumentException('Invalid normalized Compose configuration.');
        }
        $volumes = $config['volumes'] ?? [];
        if (! is_array($volumes)) {
            throw new \InvalidArgumentException('Invalid normalized Compose volumes.');
        }

        $names = [];
        foreach ($volumes as $key => $definition) {
            if (! is_array($definition)) {
                throw new \InvalidArgumentException('Invalid normalized Compose volume.');
            }
            $external = $definition['external'] ?? false;
            if ($external === false) {
                continue;
            }
            if ($external !== true) {
                throw new \InvalidArgumentException('External volume definition is not normalized.');
            }
            $name = $definition['name'] ?? null;
            if (! is_string($name) || ! preg_match('/\A[a-zA-Z0-9][a-zA-Z0-9_.-]+\z/D', $name)) {
                throw new \InvalidArgumentException('Invalid resolved external volume name.');
            }
            if ($name === 'mad4b-registry-oauth-state-configuration-required') {
                throw new \InvalidArgumentException('Protected OAuth state volume must be explicitly configured.');
            }
            $names[] = $name;
        }

        return array_values(array_unique($names));
    }

    /**
     * Identify a candidate, not proof of OAuth content or permission to bind.
     * Only exact project and logical volume labels qualify. Foreign consumers
     * and multiple matches are excluded; names or prefixes alone never qualify.
     */
    public static function registryStateCandidate(array $observations, string $project): ?string
    {
        $matches = [];
        foreach ($observations as $row) {
            $name = $row['name'] ?? null;
            if (! is_string($name) || ! preg_match('/\A[a-zA-Z0-9][a-zA-Z0-9_.-]+\z/D', $name)
                || $name === 'mad4b-registry-oauth-state-configuration-required'
                || ($row['project'] ?? null) !== $project
                || ($row['logical'] ?? null) !== 'oauth-state') {
                continue;
            }
            // Ambiguous ownership must not be converted into a usable candidate.
            if (! isset($row['consumers']) || ! is_array($row['consumers'])) {
                return null;
            }
            foreach ($row['consumers'] as $consumer) {
                if (($consumer['project'] ?? null) !== $project || ($consumer['service'] ?? null) !== 'oauth-redis') {
                    return null;
                }
            }
            $matches[] = $name;
        }

        return count($matches) === 1 ? $matches[0] : null;
    }

    public static function needsRegistryStateDiscovery(string $resolved): bool
    {
        $config = json_decode($resolved, true, flags: JSON_THROW_ON_ERROR);
        $volume = $config['volumes']['oauth-state'] ?? [];

        return ($volume['external'] ?? false) === true
            && ($volume['name'] ?? null) === 'mad4b-registry-oauth-state-configuration-required';
    }

    /**
     * Derive reuse candidates from normalized Compose, not service names or
     * credentials. Image equality permits cache reuse only. An external
     * network is a dependency, never evidence of an authorization grant.
     * A shared writable volume is not a reusable service.
     */
    public static function sharedResources(string $resolved): array
    {
        $config = json_decode($resolved, true, flags: JSON_THROW_ON_ERROR);
        $images = [];
        $mounts = [];
        $externalNetworks = [];
        foreach ($config['services'] ?? [] as $serviceName => $service) {
            $image = $service['image'] ?? null;
            if (is_string($image) && $image !== '') {
                $images[$image][] = $serviceName;
            }
            foreach ($service['volumes'] ?? [] as $mount) {
                if (! is_array($mount) || ($mount['type'] ?? null) !== 'volume') {
                    continue;
                }
                $definition = $config['volumes'][$mount['source'] ?? ''] ?? [];
                $native = $definition['name'] ?? null;
                if (! is_string($native) || $native === '') {
                    continue;
                }
                $mounts[$native][] = [
                    'service' => $serviceName,
                    'read_only' => ($mount['read_only'] ?? false) === true,
                ];
            }
            foreach (array_keys($service['networks'] ?? []) as $logical) {
                $network = $config['networks'][$logical] ?? [];
                if (($network['external'] ?? false) === true && is_string($network['name'] ?? null)) {
                    $externalNetworks[$network['name']][] = $serviceName;
                }
            }
        }

        $sharedVolumes = [];
        foreach ($mounts as $name => $consumers) {
            if (count($consumers) < 2) {
                continue;
            }
            $writers = count(array_filter($consumers, fn ($mount) => ! $mount['read_only']));
            $sharedVolumes[$name] = [
                'consumers' => count($consumers),
                'writers' => $writers,
                'policy' => $writers === 0 ? 'READ_ONLY_CANDIDATE' : 'APPLICATION_COMPATIBILITY_REQUIRED',
            ];
        }

        return [
            'image_reuse_candidates' => array_filter($images, fn ($services) => count($services) > 1),
            'external_network_dependencies' => $externalNetworks,
            'shared_volume_dependencies' => $sharedVolumes,
            'authorization_inferred' => false,
        ];
    }

    /**
     * Only the existing deployment's Redis may consume its protected OAuth
     * state. This is a preflight conflict check, not a lock against changes
     * after observation, and not a grant to attach arbitrary existing state.
     */
    public static function protectedStateConsumersAreCompatible(array $consumers, string $project): bool
    {
        if (count($consumers) > 1) {
            return false;
        }
        foreach ($consumers as $consumer) {
            if (! is_array($consumer)
                || ($consumer['project'] ?? null) !== $project
                || ($consumer['service'] ?? null) !== 'oauth-redis') {
                return false;
            }
        }

        return true;
    }

    public static function protectedRegistryStateName(string $resolved): ?string
    {
        $config = json_decode($resolved, true, flags: JSON_THROW_ON_ERROR);
        $definition = $config['volumes']['oauth-state'] ?? [];
        $service = $config['services']['oauth-redis'] ?? [];
        if (($definition['external'] ?? false) !== true) {
            return null;
        }
        foreach ($service['volumes'] ?? [] as $mount) {
            if (($mount['type'] ?? null) === 'volume'
                && ($mount['source'] ?? null) === 'oauth-state'
                && ($mount['target'] ?? null) === '/data') {
                return $definition['name'] ?? null;
            }
        }

        return null;
    }

    /**
     * Resolve the actual prior Redis data mount, including anonymous volumes.
     * A matching name or an orphan volume is not sufficient. Only one
     * existing, same-project Redis container and its writable local data
     * mount qualify; consumer exclusivity is checked separately on the host.
     */
    public static function mountedRegistryState(array $rows, string $project): ?string
    {
        if (count($rows) !== 1 || ! is_array($rows[0])) {
            return null;
        }
        $row = $rows[0];
        if (($row['project'] ?? null) !== $project
            || ($row['service'] ?? null) !== 'oauth-redis'
            || ($row['owner'] ?? null) !== $project
            || ! in_array($row['state'] ?? null, ['running', 'exited'], true)
            || ! is_array($row['mounts'] ?? null)) {
            return null;
        }
        $data = array_values(array_filter($row['mounts'], fn ($mount) => is_array($mount) && ($mount['destination'] ?? null) === '/data'));
        if (count($data) !== 1) {
            return null;
        }
        $mount = $data[0];
        $name = $mount['name'] ?? null;
        if (($mount['type'] ?? null) !== 'volume'
            || ($mount['driver'] ?? null) !== 'local'
            || ($mount['rw'] ?? null) !== true
            || ! is_string($name)
            || ! preg_match('/\A[a-zA-Z0-9][a-zA-Z0-9_.-]+\z/D', $name)
            || $name === 'mad4b-registry-oauth-state-configuration-required') {
            return null;
        }

        return $name;
    }

    /**
     * Classify only. This increment deliberately has no release path:
     * local observations cannot authorize deployment or establish remote
     * settlement, even when every reported flag happens to be true.
     */
    public static function registryDeploymentHoldReason(mixed $report, string $candidate): string
    {
        if (! preg_match('/\A[a-f0-9]{40}\z/D', $candidate)) {
            return 'exact_candidate_required';
        }
        if (! is_array($report) || ($report['contract'] ?? null) !== 'registry.deployment-observation.v1') {
            return 'deployment_observation_unavailable';
        }
        $fence = $report['deployment_admission_fence'] ?? null;
        if (! is_array($fence) || ($fence['state'] ?? null) !== 'PAUSED') {
            return 'deployment_fence_not_paused';
        }
        if (($fence['candidate_sha'] ?? null) !== $candidate) {
            return 'deployment_candidate_mismatch';
        }
        $direct = $report['direct_execution'] ?? null;
        $continuity = $report['execution_continuity'] ?? null;
        $debt = $report['execution_evidence_debt'] ?? null;
        if (! is_array($direct) || ($direct['state'] ?? null) !== 'NO_MARKERS_OBSERVED'
            || ($direct['outstanding_count'] ?? null) !== 0
            || ($report['active_jobs_observed'] ?? null) !== 0
            || ($report['active_workflow_tasks'] ?? null) !== 0
            || ! is_array($continuity) || ($continuity['local_observation_complete'] ?? null) !== true) {
            return 'local_execution_unsettled_or_unverified';
        }
        if (! is_array($debt) || ($debt['state'] ?? null) !== 'NO_LOCAL_GAPS_OBSERVED') {
            return 'unresolved_execution_evidence';
        }
        if (($continuity['remote_settlement_verified'] ?? null) !== true
            || ($report['remote_process_tree_verified'] ?? null) !== true) {
            return 'remote_settlement_unverified';
        }

        return 'release_interlock_not_qualified';
    }

    /** Replace only the unresolved declaration, not an operator choice. */
    public static function bindMountedRegistryState(array $compose, string $name): array
    {
        $expected = '${REGISTRY_OAUTH_STATE_VOLUME:-mad4b-registry-oauth-state-configuration-required}';
        if (($compose['volumes']['oauth-state']['external'] ?? false) !== true
            || ($compose['volumes']['oauth-state']['name'] ?? null) !== $expected
            || ! preg_match('/\A[a-zA-Z0-9][a-zA-Z0-9_.-]+\z/D', $name)
            || $name === 'mad4b-registry-oauth-state-configuration-required') {
            throw new \InvalidArgumentException('Protected state declaration is not eligible for automatic binding.');
        }
        $compose['volumes']['oauth-state']['name'] = $name;

        return $compose;
    }
}
