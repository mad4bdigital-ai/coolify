<?php
$p = json_decode(file_get_contents('php://stdin'), true);
$expected_keys = ['home', 'siteurl'];
if (!is_array($p) || !isset($p['old'], $p['new'], $p['db'], $p['environment'])
    || !is_array($p['old']) || !is_array($p['new'])
    || array_diff(array_keys($p['old']), $expected_keys) || array_diff($expected_keys, array_keys($p['old']))
    || array_diff(array_keys($p['new']), $expected_keys) || array_diff($expected_keys, array_keys($p['new']))
    || !is_string($p['old']['home']) || !is_string($p['old']['siteurl'])
    || !is_string($p['new']['home']) || !is_string($p['new']['siteurl'])
    || !is_string($p['db']) || !preg_match('/^[a-f0-9]{64}$/', $p['db'])
    || !is_string($p['environment']) || !in_array($p['environment'], ['staging', 'production'], true)) {
    echo 'INVALID_INPUT'; return;
}
global $wpdb;
if (wp_get_environment_type() !== $p['environment']
    || !hash_equals($p['db'], hash('sha256', (string)$wpdb->get_var('SELECT DATABASE()')))) {
    echo 'IDENTITY_MISMATCH'; return;
}
$invalidate_options_cache = function () {
    wp_cache_delete('alloptions', 'options');
    wp_cache_delete('notoptions', 'options');
    wp_cache_delete('home', 'options');
    wp_cache_delete('siteurl', 'options');
};
$table = (string)$wpdb->options;
if (!preg_match('/^[A-Za-z0-9_]+$/', $table)) { echo 'INVALID_INPUT'; return; }
$engine = $wpdb->get_var($wpdb->prepare(
    'SELECT ENGINE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', $table));
if (strtoupper((string)$engine) !== 'INNODB') { echo 'OPTIONS_TABLE_NOT_INNODB'; return; }
if ($wpdb->query('START TRANSACTION') === false) { echo 'TRANSACTION_UNAVAILABLE'; return; }
$sql = "SELECT option_name, option_value FROM `{$table}` WHERE option_name IN ('home','siteurl') FOR UPDATE";
$rows = $wpdb->get_results($sql, ARRAY_A);
if (!is_array($rows) || count($rows) !== 2) { $wpdb->query('ROLLBACK'); echo 'OPTIONS_NOT_UNIQUE'; return; }
$current = [];
foreach ($rows as $row) { $current[$row['option_name']] = (string)$row['option_value']; }
if (!isset($current['home'], $current['siteurl'])) { $wpdb->query('ROLLBACK'); echo 'OPTIONS_NOT_UNIQUE'; return; }
if ($current['home'] === $p['new']['home'] && $current['siteurl'] === $p['new']['siteurl']) {
    $committed = $wpdb->query('COMMIT');
    $invalidate_options_cache();
    if ($committed === false) { echo 'OUTCOME_UNKNOWN'; return; }
    echo 'ALREADY_APPLIED'; return;
}
if (!hash_equals($p['old']['home'], $current['home'])
    || !hash_equals($p['old']['siteurl'], $current['siteurl'])) {
    $wpdb->query('ROLLBACK'); echo 'PRECONDITION_FAILED'; return;
}
foreach (['home', 'siteurl'] as $name) {
    if ($p['old'][$name] === $p['new'][$name]) { continue; }
    $changed = $wpdb->query($wpdb->prepare(
        "UPDATE `{$table}` SET option_value = %s WHERE option_name = %s AND BINARY option_value = BINARY %s",
        $p['new'][$name], $name, $p['old'][$name]));
    if ($changed !== 1) { $wpdb->query('ROLLBACK'); echo 'CAS_NOT_APPLIED'; return; }
}
$committed = $wpdb->query('COMMIT');
$invalidate_options_cache();
if ($committed === false) { echo 'OUTCOME_UNKNOWN'; return; }
$verified_rows = $wpdb->get_results($sql, ARRAY_A);
$verified = [];
if (is_array($verified_rows)) {
    foreach ($verified_rows as $row) { $verified[$row['option_name']] = (string)$row['option_value']; }
}
echo isset($verified['home'], $verified['siteurl'])
    && hash_equals($p['new']['home'], $verified['home'])
    && hash_equals($p['new']['siteurl'], $verified['siteurl'])
    ? 'APPLIED_VERIFIED' : 'READBACK_UNCERTAIN';
