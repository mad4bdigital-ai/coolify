<?php

namespace App\Support;

final class ComposeNetworkMigrationPreflight
{
    /** Resolved, non-external networks only. External networks are not recreated by Compose. */
    public static function candidates(string $resolved): array
    {
        $config = json_decode($resolved, true, flags: JSON_THROW_ON_ERROR);
        $networks = $config['networks'] ?? [];
        if (! is_array($networks)) {
            throw new \InvalidArgumentException('Invalid Compose networks.');
        }
        $result = [];
        foreach ($networks as $definition) {
            if (! is_array($definition) || ! in_array($definition['external'] ?? false, [true, false], true)) {
                throw new \InvalidArgumentException('Invalid normalized network.');
            }
            if (($definition['external'] ?? false) === true) {
                continue;
            }
            $name = $definition['name'] ?? null;
            if (! is_string($name) || ! preg_match('/\A[a-zA-Z0-9][a-zA-Z0-9_.-]*\z/D', $name) || isset($result[$name])) {
                throw new \InvalidArgumentException('Invalid or duplicate network name.');
            }
            $result[$name] = $definition;
        }

        return $result;
    }

    /** Parse a bounded Docker network listing; exact names, never substring matches. */
    public static function inventory(string $raw): array
    {
        if (strlen($raw) > 1048576) {
            throw new \InvalidArgumentException('Network inventory too large.');
        }
        $result = [];
        foreach (preg_split('/\R/', trim($raw), -1, PREG_SPLIT_NO_EMPTY) as $line) {
            if (! preg_match('/\A([a-f0-9]{64}) ([a-zA-Z0-9][a-zA-Z0-9_.-]*)\z/D', $line, $match) || isset($result[$match[2]])) {
                throw new \InvalidArgumentException('Ambiguous network inventory.');
            }
            $result[$match[2]] = $match[1];
        }

        return $result;
    }

    /**
     * Conservative observation, not a reproduction of the Compose network hash.
     * Ignore Compose's bookkeeping labels; compare explicit network attributes.
     * Never authorize removal or detachment, even for same-project consumers.
     */
    public static function assess(array $desired, array $actual, string $id): array
    {
        if (($actual['id'] ?? null) !== $id || ($actual['name'] ?? null) !== ($desired['name'] ?? null)
            || ! is_int($actual['endpoints'] ?? null) || $actual['endpoints'] < 0
            || ! is_bool($actual['internal'] ?? null) || ! is_bool($actual['attachable'] ?? null)
            || ! is_string($actual['driver'] ?? null)) {
            throw new \InvalidArgumentException('Network observation incomplete or changed.');
        }

        $labels = static function ($value): array {
            if ($value === null) {
                return [];
            }
            if (! is_array($value)) {
                throw new \InvalidArgumentException('Invalid network labels.');
            }
            $out = [];
            foreach ($value as $key => $v) {
                if (! is_string($key) || ! is_string($v)) {
                    throw new \InvalidArgumentException('Invalid network label.');
                }
                if (! str_starts_with($key, 'com.docker.compose.')) {
                    $out[$key] = $v;
                }
            }
            ksort($out);

            return $out;
        };
        $changed = [];
        if ($labels($desired['labels'] ?? []) !== $labels($actual['labels'] ?? [])) {
            $changed[] = 'labels';
        }
        foreach (['internal', 'attachable', 'driver'] as $key) {
            if (array_key_exists($key, $desired) && $desired[$key] !== $actual[$key]) {
                $changed[] = $key;
            }
        }
        if (($desired['internal'] ?? false) !== $actual['internal'] && ! in_array('internal', $changed, true)) {
            $changed[] = 'internal';
        }
        foreach (['enable_ipv6', 'enable_ipv4'] as $key) {
            if (array_key_exists($key, $desired) && (! array_key_exists($key, $actual) || $desired[$key] !== $actual[$key])) {
                $changed[] = $key;
            }
        }
        foreach (($desired['driver_opts'] ?? []) as $key => $value) {
            if (! is_scalar($value) || (string) $value !== ($actual['options'][$key] ?? null)) {
                $changed[] = 'driver_opts';
                break;
            }
        }

        return ['changed' => $changed, 'endpoints' => $actual['endpoints'],
            'blocked' => $changed !== [] && $actual['endpoints'] > 0];
    }
}
