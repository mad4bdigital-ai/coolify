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
}
