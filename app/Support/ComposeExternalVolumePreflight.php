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
}
